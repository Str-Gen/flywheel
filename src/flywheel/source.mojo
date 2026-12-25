"""Positioned reads and overlapping windows for stable regular files."""

from std.math import align_up
from std.ffi import external_call, get_errno
from std.io import FileHandle, RawFileDescriptor
from std.sys.info import CompilationTarget
from max.gpu.host import DeviceBuffer, DeviceContext
from max.algorithm import parallelize
from ._binding import Binding, CAN_BIND
from ._posix import (
    CHUNK_BYTES,
    DIRECT_ALIGN,
    MAX_READ_BYTES,
    Region,
    pread_all,
)
from ._ring import Ring
from .method import ReadMethod, TransferKind


# An origin inside a FileWindows, in the way List tracks its elements. Every
# mut self call invalidates it, so using a stale view does not compile.
# _get_owned_interior is private to the standard library. Keep it in this one
# alias so that a Mojo upgrade has one place to fix.
comptime _WindowOrigin[origin: Origin] = origin._get_owned_interior["window"]


# fcntl commands.
comptime _F_GETFL = Int32(3)
comptime _F_SETFL = Int32(4)
# Give each parallel reader at least this much.
comptime _READER_BYTES = 512 << 10


trait DeviceConsumer:
    """Consume read-only windows on the supplied stream, in file order."""

    def consume(
        mut self, ctx: DeviceContext[], offset: Int, data: DeviceBuffer[.uint8]
    ) raises:
        """Enqueue work on ctx. Do not retain data after returning."""
        ...


struct Window[origin: ImmOrigin](Copyable, Sized):
    """One window of a file, borrowed until the source is next changed.

    The length excludes the lookahead, which only bytes includes.
    """

    var offset: Int
    """File offset of the first byte."""
    var bytes: ImmSpan[Byte, Self.origin]
    """The window followed by any lookahead."""
    var _count: Int

    def __init__(
        out self, offset: Int, bytes: ImmSpan[Byte, Self.origin], count: Int
    ):
        self.offset = offset
        self.bytes = bytes
        self._count = count

    def __len__(self) -> Int:
        return self._count

    def body(self) -> ImmSpan[Byte, Self.origin]:
        """The window without lookahead. Bodies never overlap."""
        return self.bytes[: self._count]


def _can_map(ctx: DeviceContext[]) raises -> Bool:
    if not ctx.device().is_host_unified():
        return False
    # Avoid registering an entire file on platforms where the device and
    # host share DRAM but cannot access one another's virtual addresses.
    try:
        var probe = ctx.enqueue_create_buffer[.uint8](1)
        _ = probe.unsafe_host_ptr()
        return True
    except:
        return False


def _direct(fd: Int32, enabled: Bool = True) raises:
    comptime if CompilationTarget.is_linux():
        # O_DIRECT. Linux arm64 inherits the ARM open flag layout.
        comptime flag = Int32(
            0o200000 if CompilationTarget.is_arm() else 0o40000
        )
        var old = external_call["fcntl", Int32](fd, _F_GETFL, Int32(0))
        var flags = (old | flag) if enabled else (old & ~flag)
        if old < 0 or external_call["fcntl", Int32](fd, _F_SETFL, flags) < 0:
            raise Error(String("O_DIRECT unavailable: ", get_errno()))
    else:
        raise Error("O_DIRECT requires Linux")


union _Lookahead(Movable):
    """What the idle staging slot holds. Payloads are window offsets."""

    case empty()
    case reading(Int)
    case ready(Int)


struct FileWindows(Movable):
    """Own two staging slots or a private mapping of a stable regular file.

    Loop over next_window, or call select before borrowing view. The window
    ends at limit, with up to lookahead extra bytes available to finish a
    record. A sequential select consumes the previously submitted read.

    Every method that can change the window takes mut self and invalidates
    borrowed bytes. The compiler rejects their use after such a call.
    """

    var _size: Int
    var _limit: Int
    var _method: ReadMethod
    var _file: FileHandle
    var _storage: Region
    var _ring: Optional[Ring]
    var _device: Optional[Binding]
    var _spill: Optional[Region]
    var _width: Int
    var _stride: Int
    var _ahead: Int
    var _slot: Int
    var _start: Int
    var _end: Int
    var _next: Int
    var _idle: _Lookahead
    var _fallback: Bool
    var _readers: Int

    def __init__(
        out self,
        path: StringSpan,
        *,
        method: ReadMethod = .auto,
        window_bytes: Int = 8 << 20,
        lookahead: Int = 0,
        readers: Int = 1,
    ) raises:
        var file = open(path, "r")
        var size = Int(file.seek(0, 2))
        var fd = RawFileDescriptor(file)._raw()
        var page = max(DIRECT_ALIGN, Int(external_call["getpagesize", Int32]()))
        if (
            size < 0
            or readers < 1
            or readers > 256
            or window_bytes < 1
            or window_bytes > MAX_READ_BYTES
            or lookahead < 0
            or lookahead > MAX_READ_BYTES
        ):
            raise Error("Invalid file or window size")
        if method == .direct:
            _direct(fd)
            if window_bytes % page:
                raise Error("Direct windows must be page multiples")
        var stride = (min(size, window_bytes + lookahead) + page - 1) & -page
        var mapped = method == .mmap
        var storage = Region(
            fd if mapped else Int32(-1),
            size if mapped else stride * (1 if size <= window_bytes else 2),
        )
        var ring: Optional[Ring] = None
        self._method = method
        match method:
            case .uring | .direct:
                ring = Ring()
            case .auto:
                self._method = .pread
                comptime if CompilationTarget.is_linux():
                    try:
                        ring = Ring()
                        self._method = .uring
                    except:
                        pass
            case .mmap | .pread:
                pass
        self._size = size
        self._file = file^
        self._storage = storage^
        self._device = None
        self._spill = None
        self._ring = ring^
        self._readers = readers
        self._width = window_bytes
        self._ahead = lookahead
        self._stride = stride
        self._fallback = method == .auto
        self._slot = 0
        self._start = 0
        self._next = 0
        self._idle = .empty()
        self._end = size if mapped else 0
        self._limit = self._end

    def size(self) -> Int:
        """File size in bytes when it was opened."""
        return self._size

    def limit(self) -> Int:
        """File offset where the selected window ends, before lookahead."""
        return self._limit

    def method(self) -> ReadMethod:
        """The read method in use. Never auto."""
        return self._method

    def window_bytes(self) -> Int:
        """The configured window size, and the most stream delivers at once."""
        return self._width

    def _fd(self) -> Int32:
        return RawFileDescriptor(self._file)._raw()

    def _count(self, pos: Int) -> Int:
        return min(self._size - pos, self._width + self._ahead)

    def _submit(mut self, pos: Int, slot: Int):
        var count = self._count(pos)
        var padded = (
            align_up(count, DIRECT_ALIGN) if self._method == .direct else count
        )
        var fd = self._fd()
        var background = self._method == .uring and count >= CHUNK_BYTES
        self._ring.value().submit(
            fd,
            self._storage.bytes()[slot : slot + padded],
            pos,
            count,
            background=background,
        )

    def _drain(mut self, pos: Int) raises -> Bool:
        """Retire the batch at pos. False means auto fell back to pread."""
        guard case .some(ref ring) = self._ring else:
            return False
        var err = ring.finish()
        if not err:
            return True
        if not self._fallback:
            raise Error(
                String("io_uring read at ", pos, " failed, errno ", err)
            )
        self._ring = None
        self._method = .pread
        return False

    def _finish(mut self) raises:
        """Retire any lookahead and keep its bytes for the next select."""
        guard case .reading(var pos) = self._idle else:
            return
        self._idle = .empty()
        if self._drain(pos):
            self._idle = .ready(pos)

    def read_into(mut self, offset: Int, dst: MutSpan[Byte, _]) raises:
        """Fill caller-owned storage without disturbing the current window.

        Any lookahead completes first and is kept for the next select.

        For direct I/O the pointer, byte count and offset must be multiples
        of 4096. Use select to handle an unaligned file tail automatically.
        """
        if offset < 0 or offset > self._size or len(dst) > self._size - offset:
            raise Error("File range out of bounds")
        if not len(dst):
            return
        if self._method == .direct and (
            (offset | Int(dst.unsafe_ptr()) | len(dst)) % DIRECT_ALIGN
        ):
            raise Error("Unaligned direct I/O request")
        self._finish()
        var fd = self._fd()
        for i in range(0, len(dst), MAX_READ_BYTES):
            var n = min(len(dst) - i, MAX_READ_BYTES)
            var part = dst[i : i + n]
            if self._ring:
                # This drain is mandatory even on errors. The caller may
                # immediately reuse or drop dst on return.
                self._ring.value().submit(fd, part, offset + i, n)
                _ = self._drain(offset + i)
            if not self._ring:
                var err = pread_all(fd, part, offset + i, n)
                if err:
                    raise Error(
                        String("pread at ", offset + i, " failed, errno ", err)
                    )

    def select(mut self, pos: Int, *, minimum: Int = 1) raises:
        """Make pos available. A rare oversized record gets its own mapping."""
        if (
            pos < 0
            or pos > self._size
            or minimum < 0
            or minimum > self._size - pos
        ):
            raise Error("File range out of bounds")
        if (
            self._start <= pos
            and pos < self._limit
            and minimum <= self._end - pos
        ):
            return
        # Always finish a speculative read before repurposing its slot.
        self._finish()
        self.synchronize()
        var idle = self._idle^
        self._idle = .empty()
        if case .some(ref device) = self._device:
            device.cache = None
        self._spill = None
        self._limit = 0
        self._start = 0
        self._end = 0
        if pos == self._size:
            self._start = pos
            self._end = pos
            self._limit = pos
            return
        if self._method == .mmap:
            self._start = 0
            self._end = self._size
            self._limit = self._size
            return
        var start = pos - pos % self._width
        var count = self._count(start)
        if minimum > count - (pos - start):
            # Do not let an untrusted multi-gigabyte block size force
            # allocation, registration, or a full disk read.
            var page = Int(external_call["getpagesize", Int32]())
            start = pos - pos % page
            self._spill = Region(self._fd(), pos - start + minimum, start)
            self._start = start
            self._end = pos + minimum
            self._limit = self._end
            return
        if case .ready(== start) = idle:
            self._slot = self._stride - self._slot
        else:
            if self._ring:
                self._submit(start, self._slot)
                _ = self._drain(start)
            if not self._ring:
                var fd = self._fd()
                var rc = _read_window(
                    fd,
                    self._storage.bytes()[self._slot : self._slot + count],
                    start,
                    self._readers,
                )
                if rc:
                    raise Error(
                        String("pread at ", start, " failed, errno ", rc)
                    )
        self._start = start
        self._end = start + count
        self._limit = start + min(self._size - start, self._width)
        if self._ring and self._limit < self._size:
            self._submit(self._limit, self._stride - self._slot)
            self._idle = .reading(self._limit)

    def next_window(
        mut self,
    ) raises -> Optional[Window[_WindowOrigin[ImmOrigin(origin_of(self))]]]:
        """Load the next window in file order, or return None at the end.

        The first call starts at offset 0. A mapping is one window covering
        the rest of the file. This position is separate from select, so the
        two can be mixed. After an error, the next call tries again.
        """
        var pos = self._next
        if pos == self._size:
            return None
        self.select(pos)
        self._next = self._limit
        return Window(pos, self.view(pos), self._limit - pos)

    def seek(mut self, pos: Int) raises:
        """Set where next_window continues, from 0 through the file size.

        This reads nothing. A parser that finished a record in the lookahead
        passes the offset just after that record.
        """
        if pos < 0 or pos > self._size:
            raise Error("Seek position out of bounds")
        self._next = pos

    def prepare_next(mut self):
        """Read ahead into the idle slot while the current device work runs.

        This call blocks on positioned reads. It has no effect on a mapping
        or an active ring. A failed speculative read is retried on demand.
        """
        if (
            self._method != .pread
            or self._spill
            or not self._limit
            or self._limit >= self._size
        ):
            return
        if case .ready(== self._limit) = self._idle:
            return
        # The previous select fenced the old slot before switching. Only
        # the current slot can still be borrowed by an accelerator.
        var fd = self._fd()
        var slot = self._stride - self._slot
        var count = self._count(self._limit)
        var rc = _read_window(
            fd,
            self._storage.bytes()[slot : slot + count],
            self._limit,
            self._readers,
        )
        if rc:
            self._idle = .empty()
        else:
            self._idle = .ready(self._limit)

    def _window(self) -> ImmSpan[Byte, _WindowOrigin[origin_of(self)]]:
        """The selected bytes from _start, including lookahead."""
        var count = self._end - self._start
        comptime origin = _WindowOrigin[origin_of(self)]
        # SAFETY: self owns both regions. The cast only narrows the origin,
        # so that any change to self ends the borrow.
        match self._spill:
            case .some(ref spill):
                var p = spill.bytes().unsafe_ptr()
                return Span(
                    unsafe_ptr=p.unsafe_origin_cast[origin](), length=count
                )
            case .none:
                var p = self._storage.bytes()[self._slot :].unsafe_ptr()
                return Span(
                    unsafe_ptr=p.unsafe_origin_cast[origin](), length=count
                )

    def view(
        self, offset: Int
    ) raises -> ImmSpan[Byte, _WindowOrigin[origin_of(self)]]:
        """Borrow initialized bytes through the lookahead or EOF.

        Staged windows need a successful select first. Any later call that
        changes this source, including enqueue, invalidates the span. Call
        view again afterwards.
        """
        if self._size and not self._end:
            raise Error("No window selected. Call select before view")
        if offset < self._start or offset > self._end:
            raise Error("Offset outside selected window")
        if offset == self._end:
            return {}
        return self._window()[offset - self._start :]

    def use_mapping(mut self) raises:
        """Switch to sparse, mapped reads on the same open file.

        Drains the current window and any lookahead. An attached device
        is rebound to the new storage using its default transfer policy.
        """
        self._finish()
        self.synchronize()
        if self._method == .mmap:
            # A selection at EOF may have narrowed the view to zero bytes.
            self._start = 0
            return
        var region = Region(self._fd(), self._size)
        if self._method == .direct:
            _direct(self._fd(), False)
        comptime if CAN_BIND:
            if case .some(ref device) = self._device:
                var ctx = device.ctx.copy()
                self._replace_mapping(region^)
                self.attach(ctx)
                return
        self._replace_mapping(region^)

    def _replace_mapping(mut self, var region: Region):
        # Drop all registrations before relinquishing the old backing.
        self._device = None
        self._ring = None
        self._spill = None
        self._storage = region^
        self._idle = .empty()
        self._slot = 0
        self._start = 0
        self._end = self._size
        self._limit = self._size
        self._method = .mmap

    def attach(mut self, ctx: DeviceContext[], *, share: Bool = False) raises:
        """Register staging pages, or share a host-addressable mapping."""
        self._finish()
        self.synchronize()
        self._device = None
        if self._fallback and not self._end and ctx.device().is_host_unified():
            # A mapping avoids readback into the same physical memory pool.
            self._ring = None
            self._method = .mmap
            self._storage = Region(self._fd(), self._size)
            self._limit = self._size
            self._end = self._size
        var n = 0 if self._method == .mmap else self._storage.length
        if self._method == .mmap and self._size and _can_map(ctx):
            # A unified accelerator can read a private mapping in place.
            # Register whole pages, while exposing at most the file length.
            var page = Int(external_call["getpagesize", Int32]())
            if self._size <= Int.max - page:
                n = (self._size + page - 1) & -page
                self._storage = Region(self._fd(), n, writable=True)
        if n == 0 and share and self._size:
            raise Error("Explicit sharing requires a writable staging window")
        self._device = Binding(ctx, self._storage.bytes()[:n], share=share)

    def transfer_kind(self) -> TransferKind:
        """The normal path to the device, or host if none is attached."""
        guard case .some(ref device) = self._device else:
            return .host
        match device.pages:
            case .shared(_):
                return .shared
            case .pinned(_):
                return .pinned
            case .unregistered():
                return .pageable

    def prefetch(mut self, pos: Int) raises:
        """Begin a pinned transfer before parsing the corresponding host view.

        Calls to enqueue within this window reuse the in-flight allocation.
        Shared pages and mappings need no separate staging allocation.
        """
        self.select(pos)
        if self._spill or self._method == .mmap:
            return
        if case .some({pages = .pinned(_), cache = .none}) = self._device:
            var bytes = self.enqueue(self._start, self._end - self._start)
            self._device.value().cache = bytes^

    def enqueue(mut self, pos: Int, count: Int) raises -> DeviceBuffer[.uint8]:
        """Read-only device bytes. Use only on the attached context before
        changing the window. Never retain a shared view after selecting again.
        """
        if count <= 0 or pos < self._start or count > self._end - pos:
            raise Error("Invalid transfer range")
        var index = -1 if self._spill else self._slot + pos - self._start
        var start = pos - self._start
        var bytes = self._window()[start : start + count]
        # SAFETY: device is borrowed mutably below, so this borrow of self
        # must end. The pages stay in place until the copy is fenced.
        var src = ImmSpan[Byte, ImmUntrackedOrigin](
            unsafe_ptr=bytes.unsafe_ptr().unsafe_origin_cast[
                ImmUntrackedOrigin
            ](),
            length=count,
        )
        guard case .some(ref device) = self._device else:
            raise Error("Call attach before enqueue")
        if case .some(ref cache) = device.cache:
            device.pending = True
            return cache.create_sub_buffer[.uint8](pos - self._start, count)
        return device.enqueue(src, index)

    def synchronize(mut self) raises:
        if case .some(ref device) = self._device:
            device.fence()

    def stream(mut self, mut consumer: Some[DeviceConsumer]) raises:
        """Deliver all bytes once. No consumer sees overlap or EOF padding."""

        def deliver(
            ctx: DeviceContext[], offset: Int, data: DeviceBuffer[.uint8]
        ) raises {mut consumer}:
            consumer.consume(ctx, offset, data)

        self._deliver(deliver)

    def for_each(
        mut self,
        ctx: DeviceContext[],
        body: Some[
            def(DeviceContext[], Int, DeviceBuffer[.uint8]) raises -> None
        ],
    ) raises:
        """Call body(ctx, offset, data) for every window, as stream does.

        Attaches ctx with the default transfer policy if no device is
        attached. An earlier attach keeps its policy, and must have used
        the same context.
        """
        comptime if CAN_BIND:
            if case .some(ref device) = self._device:
                if device.ctx != ctx:
                    raise Error("A different device context is attached")
            else:
                self.attach(ctx)
        self._deliver(body)

    def _deliver(
        mut self,
        body: Some[
            def(DeviceContext[], Int, DeviceBuffer[.uint8]) raises -> None
        ],
    ) raises:
        guard case .some(ref device) = self._device else:
            raise Error("Call attach before streaming to a device")
        var ctx: DeviceContext[]
        comptime if CAN_BIND:
            ctx = device.ctx.copy()
        else:
            raise Error("No accelerator target")
        try:
            var pos = 0
            while pos < self._size:
                self.select(pos)
                var count = min(self._limit - pos, self._width)
                var data = self.enqueue(pos, count)
                body(ctx, pos, data)
                pos += count
                self.prepare_next()
        except e:
            # Preserve the read or consumer error. A failed fence leaves
            # the binding pending for the next selection or destruction.
            try:
                self.synchronize()
            except:
                pass
            raise e^
        self.synchronize()

    def __deinit__(deinit self):
        # Drop in this order even when a consumer throws or stops early.
        _ = self._ring^
        _ = self._device^
        _ = self._storage^


def _read_window(
    fd: Int32, dst: MutSpan[Byte, _], start: Int, readers: Int
) -> Int:
    var count = len(dst)
    var tasks = min(readers, count // _READER_BYTES)
    if tasks <= 1:
        return pread_all(fd, dst, start, count)
    var errors = List[Int](length=tasks, fill=0)
    var results = errors.unsafe_ptr()

    def read_part(i: Int) {imm}:
        # SAFETY: disjoint subranges of the selected slot. Join every
        # reader before returning, including when a sibling reports EOF.
        var lo = i * count // tasks
        var n = (i + 1) * count // tasks - lo
        results.unsafe_offset(i)[] = pread_all(
            fd, dst[lo : lo + n], start + lo, n
        )

    parallelize(read_part, tasks, tasks)
    for result in errors:
        if result:
            return result
    return 0

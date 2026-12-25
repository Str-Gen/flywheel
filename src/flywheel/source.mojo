"""Positioned reads and overlapping windows for stable regular files."""

from std.ffi import external_call, get_errno
from std.io import FileHandle, RawFileDescriptor
from std.sys.info import CompilationTarget
from max.gpu.host import DeviceContext
from max.algorithm import parallelize
from ._binding import Binding, Bytes, CAN_BIND
from ._posix import Region, pread_all
from ._ring import Ring


trait DeviceConsumer(Movable):
    """Consume read-only windows on the supplied stream, in file order."""

    def consume(
        mut self, ctx: DeviceContext[], offset: Int, data: Bytes
    ) raises:
        """Enqueue work on ctx. Do not retain data after returning."""
        ...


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
        # F_GETFL / F_SETFL. Linux arm64 inherits the ARM open flag layout.
        comptime flag = Int32(
            0o200000 if CompilationTarget.is_arm() else 0o40000
        )
        var old = external_call["fcntl", Int32](fd, Int32(3), Int32(0))
        var flags = (old | flag) if enabled else (old & ~flag)
        if old < 0 or external_call["fcntl", Int32](fd, Int32(4), flags) < 0:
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

    Call select before borrowing view. The window ends at limit, with up to
    lookahead extra bytes available to finish a record. A sequential select
    consumes the previously submitted read. Seeking cancels no live memory.
    """

    var size: Int
    var limit: Int
    var method: String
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
    var _idle: _Lookahead
    var _fallback: Bool
    var _readers: Int

    def __init__(
        out self,
        path: StringSpan,
        *,
        method: StringSpan = "auto",
        window_bytes: Int = 8 << 20,
        lookahead: Int = 0,
        readers: Int = 1,
    ) raises:
        var file = open(path, "r")
        var size = Int(file.seek(0, 2))
        var fd = RawFileDescriptor(file)._raw()
        var page = max(4096, Int(external_call["getpagesize", Int32]()))
        if (
            size < 0
            or readers < 1
            or readers > 256
            or window_bytes < 1
            or window_bytes > (1 << 30)
            or lookahead < 0
            or lookahead > (1 << 30)
        ):
            raise Error("Invalid file or window size")
        match method:
            case "auto" | "mmap" | "pread" | "uring":
                pass
            case "direct":
                _direct(fd)
                if window_bytes % page:
                    raise Error("Direct windows must be page multiples")
            case _:
                raise Error("Choose auto, mmap, pread, uring or direct")
        var stride = (min(size, window_bytes + lookahead) + page - 1) & -page
        var mapped = method == "mmap"
        var storage = Region(
            fd if mapped else Int32(-1),
            size if mapped else stride * (1 if size <= window_bytes else 2),
        )
        var ring: Optional[Ring] = None
        self.method = String(method)
        match method:
            case "uring" | "direct":
                ring = Ring()
            case "auto":
                try:
                    ring = Ring()
                    self.method = "uring"
                except:
                    self.method = "pread"
            case _:
                pass
        self.size = size
        self._file = file^
        self._storage = storage^
        self._device = None
        self._spill = None
        self._ring = ring^
        self._readers = readers
        self._width = window_bytes
        self._ahead = lookahead
        self._stride = stride
        self._fallback = method == "auto"
        self._slot = 0
        self._start = 0
        self._idle = .empty()
        self._end = size if mapped else 0
        self.limit = self._end

    def _fd(self) -> Int32:
        return RawFileDescriptor(self._file)._raw()

    def _count(self, pos: Int) -> Int:
        return min(self.size - pos, self._width + self._ahead)

    def _submit(mut self, pos: Int, slot: Int):
        var count = self._count(pos)
        var padded = (
            (count + 4095) & ~4095
        ) if self.method == "direct" else count
        var fd = self._fd()
        self._ring.value().submit(
            fd,
            self._storage.address + slot,
            pos,
            count,
            padded,
            background=self.method == "uring" and count >= (1 << 20),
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
        self.method = "pread"
        return False

    def _finish(mut self) raises:
        """Retire any lookahead and keep its bytes for the next select."""
        guard case .reading(var pos) = self._idle else:
            return
        self._idle = .empty()
        if self._drain(pos):
            self._idle = .ready(pos)

    def read_into(mut self, offset: Int, dst: MutSpan[UInt8, _]) raises:
        """Fill caller-owned storage without disturbing the current window.

        Any lookahead completes first and is kept for the next select.

        For direct I/O the pointer, byte count and offset must be multiples
        of 4096. Use select to handle an unaligned file tail automatically.
        """
        if offset < 0 or offset > self.size or len(dst) > self.size - offset:
            raise Error("File range out of bounds")
        if not len(dst):
            return
        var address = Int(dst.unsafe_ptr())
        if self.method == "direct" and ((offset | address | len(dst)) & 4095):
            raise Error("Unaligned direct I/O request")
        self._finish()
        var fd = self._fd()
        for i in range(0, len(dst), 1 << 30):
            var n = min(len(dst) - i, 1 << 30)
            if self._ring:
                # This drain is mandatory even on errors. The caller may
                # immediately reuse or drop dst on return.
                self._ring.value().submit(fd, address + i, offset + i, n, n)
                _ = self._drain(offset + i)
            if not self._ring:
                var err = pread_all(fd, address + i, offset + i, n, n)
                if err:
                    raise Error(
                        String("pread at ", offset + i, " failed, errno ", err)
                    )

    def select(mut self, pos: Int, *, minimum: Int = 1) raises:
        """Make pos available. A rare oversized record gets its own mapping."""
        if (
            pos < 0
            or pos > self.size
            or minimum < 0
            or minimum > self.size - pos
        ):
            raise Error("File range out of bounds")
        if (
            self._start <= pos
            and pos < self.limit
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
        self.limit = 0
        self._start = 0
        self._end = 0
        if pos == self.size:
            self._start = pos
            self._end = pos
            self.limit = pos
            return
        if self.method == "mmap":
            self._start = 0
            self._end = self.size
            self.limit = self.size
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
            self.limit = self._end
            return
        if case .ready(== start) = idle:
            self._slot = self._stride - self._slot
        else:
            if self._ring:
                self._submit(start, self._slot)
                _ = self._drain(start)
            if not self._ring:
                var rc = _read_window(
                    self._fd(),
                    self._storage.address + self._slot,
                    start,
                    count,
                    self._readers,
                )
                if rc:
                    raise Error(
                        String("pread at ", start, " failed, errno ", rc)
                    )
        self._start = start
        self._end = start + count
        self.limit = start + min(self.size - start, self._width)
        if self._ring and self.limit < self.size:
            self._submit(self.limit, self._stride - self._slot)
            self._idle = .reading(self.limit)

    def prepare_next(mut self):
        """Read ahead into the idle slot while the current device work runs.

        This call blocks on positioned reads. It has no effect on a mapping
        or an active ring. A failed speculative read is retried on demand.
        """
        if (
            self.method != "pread"
            or self._spill
            or not self.limit
            or self.limit >= self.size
        ):
            return
        if case .ready(== self.limit) = self._idle:
            return
        # The previous select fenced the old slot before switching. Only
        # the current slot can still be borrowed by an accelerator.
        var rc = _read_window(
            self._fd(),
            self._storage.address + (self._stride - self._slot),
            self.limit,
            self._count(self.limit),
            self._readers,
        )
        if rc:
            self._idle = .empty()
        else:
            self._idle = .ready(self.limit)

    def _window(self) -> Int:
        """Host address of the byte at _start."""
        match self._spill:
            case .some(ref spill):
                return spill.address
            case .none:
                return self._storage.address + self._slot

    def view(self, offset: Int) raises -> ImmSpan[UInt8, origin_of(self)]:
        """Borrow initialized bytes through the lookahead or EOF.

        Staged windows need a successful select first. Do not use the span
        after the next select, which can overwrite the same memory.
        """
        if self.size and not self._end:
            raise Error("No window selected. Call select before view")
        if offset < self._start or offset > self._end:
            raise Error("Offset outside selected window")
        if offset == self._end:
            return {}
        var p = self._window()
        return Span(
            unsafe_ptr=ImmPointer[UInt8, origin_of(self)](
                unsafe_from_address=p + (offset - self._start)
            ),
            length=self._end - offset,
        )

    def use_mapping(mut self) raises:
        """Switch to sparse, mapped reads on the same open file.

        Drains the current window and any lookahead. An attached device
        is rebound to the new storage using its default transfer policy.
        """
        self._finish()
        self.synchronize()
        if self.method == "mmap":
            # A selection at EOF may have narrowed the view to zero bytes.
            self._start = 0
            return
        var region = Region(self._fd(), self.size)
        if self.method == "direct":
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
        self._end = self.size
        self.limit = self.size
        self.method = "mmap"

    def attach(mut self, ctx: DeviceContext[], *, share: Bool = False) raises:
        """Register staging pages, or share a host-addressable mapping."""
        self._finish()
        self.synchronize()
        self._device = None
        if self._fallback and not self._end and ctx.device().is_host_unified():
            # A mapping avoids readback into the same physical memory pool.
            self._ring = None
            self.method = "mmap"
            self._storage = Region(self._fd(), self.size)
            self.limit = self.size
            self._end = self.size
        var n = 0 if self.method == "mmap" else self._storage.length
        if self.method == "mmap" and self.size and _can_map(ctx):
            # A unified accelerator can read a private mapping in place.
            # Register whole pages, while exposing at most the file length.
            var page = Int(external_call["getpagesize", Int32]())
            if self.size <= Int.max - page:
                n = (self.size + page - 1) & -page
                self._storage = Region(self._fd(), n, writable=True)
        if n == 0 and share and self.size:
            raise Error("Explicit sharing requires a writable staging window")
        self._device = Binding(ctx, self._storage.address, n, share=share)

    def transfer_kind(self) -> StaticString:
        guard case .some(ref device) = self._device else:
            return "host"
        match device.pages:
            case .shared(_):
                return "shared"
            case .pinned(_):
                return "pinned"
            case .unregistered():
                return "pageable"

    def prefetch(mut self, pos: Int) raises:
        """Begin a pinned transfer before parsing the corresponding host view.

        Calls to enqueue within this window reuse the in-flight allocation.
        Shared pages and mappings need no separate staging allocation.
        """
        self.select(pos)
        if self._spill or self.method == "mmap":
            return
        if case .some({pages = .pinned(_), cache = .none}) = self._device:
            var bytes = self.enqueue(self._start, self._end - self._start)
            self._device.value().cache = bytes^

    def enqueue(mut self, pos: Int, count: Int) raises -> Bytes:
        """Read-only device bytes. Use only on the attached context before
        changing the window. Never retain a shared view after selecting again.
        """
        if count <= 0 or pos < self._start or count > self._end - pos:
            raise Error("Invalid transfer range")
        var index = -1 if self._spill else self._slot + pos - self._start
        var p = self._window()
        guard case .some(ref device) = self._device else:
            raise Error("Call attach before enqueue")
        if case .some(ref cache) = device.cache:
            device.pending = True
            return cache.create_sub_buffer[.uint8](pos - self._start, count)
        var src = ImmSpan[UInt8, ImmUntrackedOrigin](
            unsafe_ptr=ImmPointer[UInt8, ImmUntrackedOrigin](
                unsafe_from_address=p + (pos - self._start)
            ),
            length=count,
        )
        return device.enqueue(src, index)

    def synchronize(mut self) raises:
        if case .some(ref device) = self._device:
            device.fence()

    def stream[C: DeviceConsumer, //](mut self, mut consumer: C) raises:
        """Deliver all bytes once. No consumer sees overlap or EOF padding."""
        guard case .some(ref device) = self._device else:
            raise Error("Call attach before streaming to a device")
        var ctx: DeviceContext[]
        comptime if CAN_BIND:
            ctx = device.ctx.copy()
        else:
            raise Error("No accelerator target")
        try:
            var pos = 0
            while pos < self.size:
                self.select(pos)
                var count = min(self.limit - pos, self._width)
                var data = self.enqueue(pos, count)
                consumer.consume(ctx, pos, data)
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
    fd: Int32, address: Int, start: Int, count: Int, readers: Int
) -> Int:
    var tasks = min(readers, count >> 19)
    if tasks <= 1:
        return pread_all(fd, address, start, count, count)
    var errors = List[Int](length=tasks, fill=0)
    var results = errors.unsafe_ptr()

    def read_part(i: Int) {imm}:
        # SAFETY: disjoint subranges of the selected slot. Join every
        # reader before returning, including when a sibling reports EOF.
        var lo = i * count // tasks
        var n = (i + 1) * count // tasks - lo
        results.unsafe_offset(i)[] = pread_all(
            fd, address + lo, start + lo, n, n
        )

    parallelize(read_part, tasks, tasks)
    for result in errors:
        if result:
            return result
    return 0

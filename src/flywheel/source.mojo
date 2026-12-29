"""Positioned reads and overlapping windows for stable regular files."""

from max.algorithm import parallelize
from max.gpu.host import DeviceBuffer, DeviceContext, DeviceEvent
from std.ffi import external_call, get_errno
from std.math import align_up
from std.memory import ArcPointer
from std.runtime import parallelism_level
from std.sys.info import CompilationTarget, num_physical_cores
from std.time import perf_counter_ns

from ._binding import CAN_BIND, Binding, Bytes, Upload, join_pair, join_streams
from ._posix import (
    DIRECT_ALIGN,
    MAX_READ_BYTES,
    Region,
    cache_visible,
    pread_all,
    prepare_cached,
    resident,
)
from ._reads import OpenFile, Reads, RequestId
from .method import ReadMethod, TransferKind


# An origin inside a window or batch owner, as List tracks its elements.
# Mutating or replacing the owner invalidates the borrowed view.
# _get_owned_interior is private to the standard library. Keep it in this one
# alias so that a Mojo upgrade has one place to fix.
comptime _WindowOrigin[origin: Origin] = origin._get_owned_interior["window"]


# fcntl commands.
comptime _F_GETFL = Int32(3)
comptime _F_SETFL = Int32(4)
# Give each parallel reader at least this much.
comptime _READER_BYTES = 512 << 10
comptime _MAX_READERS = 256


trait DeviceConsumer:
    """A consumer of read-only device windows in file order."""

    def consume(mut self, ctx: DeviceContext[], window: DeviceWindow) raises:
        """Enqueues work on one contiguous part of the file.

        Args:
            ctx: The only context on which to enqueue work.
            window: The file offset and the read-only device bytes.

        Raises:
            Error: If the consumer cannot process this window.

        Safety:
            Queue every use on `ctx` before returning. Do not retain
            `window.bytes` or any view of it.
        """
        ...


struct Window[origin: ImmOrigin](Copyable, Sized):
    """One window of a file, borrowed until the source is next changed.

    Read `body()` for disjoint scan results or `bytes` for the extra
    lookahead used to finish a record.

    Parameters:
        origin: The lifetime of the selected bytes.
    """

    var offset: Int
    """File offset of the first byte."""
    var bytes: ImmSpan[Byte, Self.origin]
    """The window followed by any lookahead."""
    var _count: Int

    def __init__(
        out self, offset: Int, bytes: ImmSpan[Byte, Self.origin], count: Int
    ):
        """Describes a body and any trailing lookahead in a borrowed span.

        Args:
            offset: Absolute file offset of the first byte.
            bytes: Body followed by any lookahead.
            count: Number of bytes in the body.

        Preconditions:
            The body must fit in the span, with `0 <= count <= len(bytes)`.
        """
        self.offset = offset
        self.bytes = bytes
        self._count = count

    def __len__(self) -> Int:
        """Measures the body of the window.

        Returns:
            The byte count excluding lookahead.
        """
        return self._count

    def body(self) -> ImmSpan[Byte, Self.origin]:
        """Borrows the window without its lookahead.

        Returns:
            The first `len(self)` bytes with the original lifetime.
        """
        return self.bytes[: self._count]


struct DeviceWindow(Copyable, Sized):
    """One window of a file on a device, without lookahead.

    This is the device counterpart of `Window`. The compiler cannot end
    the borrow of a device buffer.

    Safety:
        Queue every use of `bytes` on the callback's context before
        returning. Never write to or retain it.
    """

    var offset: Int
    """File offset of the first byte."""
    var bytes: DeviceBuffer[.uint8]
    """The read-only window, without lookahead or padding."""

    def __init__(out self, offset: Int, bytes: DeviceBuffer[.uint8]):
        """Describes device bytes by their position in the file.

        Args:
            offset: Absolute file offset of the first byte.
            bytes: The device copy or shared view of the window.
        """
        self.offset = offset
        self.bytes = bytes

    def __len__(self) -> Int:
        """Measures the window.

        Returns:
            The byte count. The last window can be shorter.
        """
        return len(self.bytes)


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


def _use_page_cache(fd: Int32) raises:
    """Clear O_DIRECT, which would require aligned positioned reads."""
    comptime if CompilationTarget.is_linux():
        # Linux arm64 inherits the ARM open flag layout.
        comptime flag = Int32(
            0o200000 if CompilationTarget.is_arm() else 0o40000
        )
        var old = external_call["fcntl", Int32](fd, _F_GETFL, Int32(0))
        if (
            old < 0
            or external_call["fcntl", Int32](fd, _F_SETFL, old & ~flag) < 0
        ):
            raise Error(String("Cannot clear O_DIRECT: ", get_errno()))


union _Lookahead(Movable):
    """What the idle staging slot holds. Payloads are window offsets."""

    case empty()
    case reading(Int, RequestId)
    case ready(Int)


struct _WindowUploads(Movable):
    """Alternate two device buffers during one pinned scan."""

    var up: DeviceContext[]
    var slots: Array[Upload, 2]
    var copied: DeviceEvent
    var index: Int
    var released: Bool

    def __init__(out self, ctx: DeviceContext[], width: Int) raises:
        def reserve(i: Int) raises {imm} -> Upload:
            return Upload(ctx, width, overlap=True)

        self.up = DeviceContext(Int(ctx.device().id), api=ctx.api())
        self.slots = Array[Upload, 2](fill_with=reserve)
        self.copied = self.up.create_event()
        self.index = 0
        self.released = False
        self.up.enqueue_wait_for(ctx)

    def send(
        mut self,
        ctx: DeviceContext[],
        src: ImmSpan[Byte, _],
        body: Some[def(Bytes) raises -> None],
    ) raises:
        ref slot = self.slots[self.index % 2]
        var early = False
        if self.index >= 2:
            # At the next callback at most one earlier consumer can still
            # be running. Refill the host before waiting for device reuse.
            var start = perf_counter_ns() if len(src) <= 64 << 10 else 0
            slot.consumed.value().synchronize()
            # A busy consumer can hide a tiny upload. Move the required
            # host wait here to spare the consumer stream a dependency.
            early = start != 0 and perf_counter_ns() - start >= 32_000
        slot.send(ctx, self.up, src, self.copied, body, wait_on_host=early)
        self.released = early
        self.index += 1


struct FileWindows(Movable):
    """Sequential and positioned reads from one stable regular file.

    Loop over `next_window` or call `select` before borrowing a `view`.
    The body ends at `limit()`. Lookahead can supply more bytes to
    finish a record.

    Each mutating call invalidates earlier host borrows. Device handles
    need explicit lifetime management when using `enqueue` directly.

    Preconditions:
        Use a single thread to drive the source. Keep the file stable
        until the source is released.

    Safety:
        Truncating a live mapping can cause a process fault. Automatic
        scans and oversized positioned views can use mappings.
    """

    var _size: Int
    var _limit: Int
    var _method: ReadMethod
    var _file: OpenFile
    # Shared only with reads in flight, never between sources.
    var _storage: ArcPointer[Region]
    var _reads: Optional[Reads]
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
    var _allow_overlap: Bool
    var _overlapped: Bool
    var _reason: Optional[String]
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
        """Opens the file and sets the sequential cursor to zero.

        Args:
            path: File to keep open for the lifetime of this source.
            method: The default `.auto` allows fallback. Other methods
                require platform and file support.
            window_bytes: Staged body size from 1 byte to 1 GiB. Defaults
                to 8 MiB. Direct I/O requires a multiple of the larger of
                4 KiB and the system page size.
            lookahead: Extra bytes per body from 0 to 1 GiB, limited by
                EOF. Defaults to 0.
            readers: Worker limit from 1 to 256 for large `pread` windows.
                Defaults to 1. Auto can raise it on device attachment.

        Raises:
            Error: If an argument is invalid, the file cannot be opened
                or sized, or required I/O resources are unavailable.
        """
        if "\x00" in path:
            raise Error("File path contains a NUL byte")
        if readers < 1 or readers > _MAX_READERS:
            raise Error(t"readers must be 1..{_MAX_READERS}, got {readers}")
        if window_bytes < 1 or window_bytes > MAX_READ_BYTES:
            raise Error(
                t"window_bytes must be 1..{MAX_READ_BYTES}, got {window_bytes}"
            )
        if lookahead < 0 or lookahead > MAX_READ_BYTES:
            raise Error(
                t"lookahead must be 0..{MAX_READ_BYTES}, got {lookahead}"
            )
        var page = max(DIRECT_ALIGN, Int(external_call["getpagesize", Int32]()))
        if method == .direct and window_bytes % page:
            raise Error(
                t"window_bytes for .direct must be a multiple of {page}, got"
                t" {window_bytes}"
            )
        var file = OpenFile(path, direct=method == .direct)
        var size = file.size()
        var stride = (min(size, window_bytes + lookahead) + page - 1) & -page
        var reads: Optional[Reads] = None
        self._method = method
        self._reason = None
        match method:
            case .uring | .direct:
                reads = Reads(direct=method == .direct)
            case .auto:
                self._method = .pread
                comptime if CompilationTarget.is_linux():
                    if (
                        min(size, window_bytes) >= 1 << 20
                        and not lookahead
                        and not window_bytes % page
                        and not resident(file.fd(), 0).or_else(True)
                    ):
                        try:
                            var direct = OpenFile(path, direct=True)
                            reads = Reads(direct=True)
                            file = direct^
                            self._method = .direct
                        except e:
                            self._reason = String(e)
                    if not reads and size > window_bytes:
                        try:
                            reads = Reads(direct=False)
                            self._method = .uring
                        except e:
                            self._reason = String(e)
            case .mmap | .pread:
                pass
        var mapped = method == .mmap
        var reserve = stride * (1 if size <= window_bytes else 2)
        if method == .auto and not reads and size <= window_bytes:
            # A single CPU window may never need anonymous staging.
            reserve = 0
        var storage = Region(
            file.fd() if mapped else Int32(-1), size if mapped else reserve
        )
        if not mapped:
            storage.prefer_large_pages()
        if self._method == .direct:
            # btrfs reads through the page cache into untouched pages.
            var bytes = storage.bytes()
            for i in range(0, len(bytes), page):
                bytes[i] = 0
        self._size = size
        self._file = file^
        self._storage = ArcPointer(storage^)
        self._device = None
        self._spill = None
        self._reads = reads^
        self._readers = readers
        self._width = window_bytes
        self._ahead = lookahead
        self._stride = stride
        self._fallback = method == .auto
        self._allow_overlap = True
        self._overlapped = False
        self._slot = 0
        self._start = 0
        self._next = 0
        self._idle = .empty()
        self._end = size if mapped else 0
        self._limit = self._end

    def size(self) -> Int:
        """Reports the original file length.

        Returns:
            The size in bytes at open time.
        """
        return self._size

    def limit(self) -> Int:
        """Locates the end of the selected body.

        Returns:
            The exclusive file offset before lookahead, or zero when
            no window is selected.
        """
        return self._limit

    def method(self) -> ReadMethod:
        """Reports the current read method.

        Returns:
            The active method after selection or fallback.
        """
        return self._method

    def readers(self) -> Int:
        """Reports the current worker limit.

        Returns:
            The maximum number of workers for a `pread` window, or
            zero for other methods.
        """
        return self._readers if self._method == .pread else 0

    def fallback_reason(self) -> Optional[String]:
        """Reports a failure encountered during automatic selection.

        Returns:
            A copy of the diagnostic, or `None` if none was recorded.
        """
        return self._reason.copy()

    def _ensure_staging(mut self) raises:
        if self._method == .pread and self._size and not self._storage[].length:
            self._storage = ArcPointer(Region(-1, self._stride))
            self._storage[].prefer_large_pages()

    def window_bytes(self) -> Int:
        """Reports the configured window width.

        Returns:
            The maximum bytes per device callback. A mapped CPU window
            can be larger.
        """
        return self._width

    def _fd(self) -> Int32:
        return self._file.fd()

    def _count(self, pos: Int) -> Int:
        return min(self._size - pos, self._width + self._ahead)

    def _start_read(mut self, pos: Int, slot: Int) raises -> RequestId:
        var count = self._count(pos)
        if self._method == .direct:
            # Read whole blocks in place, except at the end of the file.
            count = min(align_up(count, DIRECT_ALIGN), self._size - pos)
        return self._reads.value().start(
            self._file, pos, self._storage, slot, count
        )

    def _wait(mut self, id: RequestId) raises -> Optional[Error]:
        """Wait for one read and return its error.

        Lookahead that finishes first becomes ready. If it failed, forget it,
        so that selecting its window reads again and reports the error.
        """
        while True:
            var done = self._reads.value().wait()
            if case .reading(var pos, == done.id) = self._idle:
                self._idle = .empty() if done.error else .ready(pos)
            if done.id == id:
                return done.error.copy()

    def _finish(mut self) raises:
        """Wait for any lookahead and keep its bytes for the next select."""
        if case .some(ref reads) = self._reads:
            # A failed foreground wait can leave a loan even with no
            # lookahead. Neither fallback nor a device may reuse its bytes.
            reads.check()
        if case .reading(_, var id) = self._idle:
            _ = self._wait(id)

    def _read_ahead(mut self, pos: Int) raises:
        """Start reading the window at pos into the idle slot."""
        if not self._reads or pos >= self._size:
            return
        match self._idle:
            case .ready(== pos) | .reading(== pos, _):
                return
            case _:
                # Unused lookahead still owns the slot until it finishes.
                self._finish()
        try:
            self._idle = .reading(
                pos, self._start_read(pos, self._stride - self._slot)
            )
        except:
            # A refused speculative submission owns no pages. The current
            # read may already be running. Never skip its wait to report a
            # lookahead error. Retry when that window is actually selected.
            self._idle = .empty()

    def _use_pread(mut self, reason: Error) raises:
        """Give up on io_uring after auto chose it and a read failed."""
        self._finish()
        if self._method == .direct:
            _use_page_cache(self._fd())
        self._reads = None
        self._method = .pread
        self._reason = String(reason)

    def _check_range(self, offset: Int, count: Int) raises:
        # Subtract only after checking offset so even Int.max is safe.
        if (
            offset < 0
            or offset > self._size
            or count < 0
            or count > self._size - offset
        ):
            raise Error(
                t"File range out of bounds (offset={offset}, count={count},"
                t" size={self._size})"
            )

    def view_at(
        mut self, offset: Int, count: Int
    ) raises -> ImmSpan[Byte, _WindowOrigin[ImmOrigin(origin_of(self))]]:
        """Borrows a range without moving the sequential cursor.

        A range that outgrows the staging window and its lookahead uses
        a temporary mapping. An empty range needs no selection.

        Args:
            offset: Absolute byte offset from zero through EOF.
            count: Number of bytes to borrow, possibly zero.

        Returns:
            Exactly `count` bytes, valid until the next mutation.

        Raises:
            Error: If the range is invalid or selection fails.
        """
        if count == 0:
            self._check_range(offset, count)
            return {}
        self.select(offset, minimum=count)
        return self.view(offset)[:count]

    def read_into(mut self, offset: Int, dst: MutSpan[Byte, _]) raises:
        """Fills caller storage without moving the cursor or selection.

        A nonempty read waits for pending lookahead and keeps its result
        for the next selection. Direct reads accept unaligned spans and
        can use a temporary buffer.

        Args:
            offset: Absolute byte offset from zero through EOF.
            dst: Destination for exactly `len(dst)` file bytes.

        Raises:
            Error: If the range is invalid or a read fails. Discard the
                contents of `dst` after a failure.

        Safety:
            If the queue cannot confirm completion after retrying, the
            process aborts before the caller can reuse a live destination.
        """
        self._check_range(offset, len(dst))
        if not len(dst):
            return
        self._finish()
        if self._reads:
            try:
                self._reads.value().read_now(self._file, offset, dst)
                return
            except e:
                if not self._fallback:
                    raise e^
                self._use_pread(e)
        for i in range(0, len(dst), MAX_READ_BYTES):
            var n = min(len(dst) - i, MAX_READ_BYTES)
            var err = pread_all(self._fd(), dst[i : i + n], offset + i, n)
            if err:
                raise Error(
                    String("pread at ", offset + i, " failed, errno ", err)
                )

    def select(mut self, pos: Int, *, minimum: Int = 1) raises:
        """Selects a window without moving the sequential cursor.

        When a range exceeds the window and its lookahead, a temporary
        mapping supplies the whole range even for staged methods.

        Args:
            pos: Absolute byte offset at which to call `view`.
            minimum: Required byte count, including any lookahead.
                Defaults to 1. At EOF only zero is valid.

        Raises:
            Error: If the range is invalid or the window cannot be loaded.
        """
        self._select(pos, minimum, released=False)

    def _select(mut self, pos: Int, minimum: Int, *, released: Bool) raises:
        self._check_range(pos, minimum)
        if (
            self._start <= pos
            and pos < self._limit
            and minimum <= self._end - pos
        ):
            return
        # A pinned stream can release the host slot as soon as its copy
        # completes. Shared pages still need the last consumer to finish.
        if not released:
            self.synchronize()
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
        var limit = start + min(self._size - start, self._width)
        var loaded = False
        if case .ready(== start) = self._idle:
            self._slot = self._stride - self._slot
            self._idle = .empty()
            loaded = True
        elif self._reads:
            var id: RequestId
            if case .reading(== start, var running) = self._idle:
                # Take over the running read. Start the one after it before
                # waiting, so that the disk always has work queued.
                id = running
                self._slot = self._stride - self._slot
                self._idle = .empty()
                self._read_ahead(limit)
            else:
                id = self._start_read(start, self._slot)
            var error = self._wait(id)
            if case .some(ref e) = error:
                if not self._fallback:
                    raise e.copy()
                self._use_pread(e)
            else:
                loaded = True
        if not loaded:
            self._ensure_staging()
            var rc = _read_window(
                self._fd(),
                self._storage[].bytes()[self._slot : self._slot + count],
                start,
                self._readers,
            )
            if rc:
                raise Error(String("pread at ", start, " failed, errno ", rc))
        self._start = start
        self._end = start + count
        self._limit = limit
        self._read_ahead(limit)

    def _looks_cached(self) -> Bool:
        # A single cached header need not represent the rest of the file.
        return resident(self._fd(), 0, self._size).or_else(False) and resident(
            self._fd(), self._size // 2, self._size
        ).or_else(False)

    def _cached_scan(mut self) raises:
        # A cached mapping can serve the entire scan without copying
        # through two staging slots. Bound its size even on a rescan.
        if (
            self._device
            or self._ahead
            or self._method == .mmap
            or self._method == .direct
            or self._spill
        ):
            return
        if self._size > self._width:
            if (
                self._size > min(32 * self._width, 256 << 20)
                or (self._end and self._end != self._size)
                or not self._looks_cached()
            ):
                return
        elif self._end:
            return
        if case .reading(_, _) = self._idle:
            return
        self._finish()
        if self._file.size() != self._size:
            raise Error("File size changed before scan")
        try:
            var region = Region(self._fd(), self._size)
            if self._size > self._width and self._size >= 32 << 20:
                if not _prepare_scan(self._fd(), region):
                    return
            self._replace_mapping(region^)
        except e:
            self._reason = String(e)

    def next_window(
        mut self,
    ) raises -> Optional[Window[_WindowOrigin[ImmOrigin(origin_of(self))]]]:
        """Advances the sequential cursor by the length of one body.

        Starts at zero unless repositioned by `seek`. A full mapping
        covers the rest of the file. A temporary mapping selected for
        a large record can also extend beyond the configured width.

        Returns:
            A borrowed window starting at the previous cursor, or `None`
            at EOF. Finish using the window before mutating this source.

        Raises:
            Error: If selection fails. The cursor stays in place.
        """
        var pos = self._next
        if pos == self._size:
            return None
        comptime if CompilationTarget.is_linux():
            if self._fallback and not pos:
                self._cached_scan()
        self.select(pos)
        self._next = self._limit
        return Window(pos, self.view(pos), self._limit - pos)

    def tell(self) -> Int:
        """Reports the sequential cursor.

        Returns:
            The next window's byte offset, equal to `size()` at EOF.
        """
        return self._next

    def seek(mut self, pos: Int) raises:
        """Moves the sequential cursor without reading any bytes.

        Args:
            pos: Absolute byte offset at which `next_window` continues.
                For a record ending in lookahead, pass the offset just
                after the record.

        Raises:
            Error: If `pos` is negative or past EOF.
        """
        if pos < 0 or pos > self._size:
            raise Error(t"Seek position must be 0..{self._size}, got {pos}")
        self._next = pos

    def prepare_next(mut self):
        """Reads ahead into the idle slot during device work.

        This blocks the caller on `pread`. It has no effect on a mapping
        or an active ring. Selection retries a failed speculative read.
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
            self._storage[].bytes()[slot : slot + count],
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
        if case .some(ref spill) = self._spill:
            return spill.bytes()[:count].unsafe_origin_cast[origin]()
        var data = self._storage[].bytes()[self._slot : self._slot + count]
        return data.as_imm().unsafe_origin_cast[origin]()

    def view(
        self, offset: Int
    ) raises -> ImmSpan[Byte, _WindowOrigin[origin_of(self)]]:
        """Borrows bytes from the current selection.

        Args:
            offset: Absolute byte offset within the selection, including
                its lookahead. At the end the result is empty.

        Returns:
            All remaining bytes through the lookahead or EOF. Reborrow
            after any mutating call, including `enqueue`.

        Raises:
            Error: If the offset is outside the selection or a nonempty
                staged file has no selection.
        """
        if self._size and not self._end:
            raise Error("No window selected. Call select before view")
        if offset < self._start or offset > self._end:
            raise Error("Offset outside selected window")
        if offset == self._end:
            return {}
        return self._window()[offset - self._start :]

    def use_mapping(mut self) raises:
        """Switches to mapped reads on the same open file.

        Drains pending work, releases staging storage and reattaches any
        device using the default transfer policy. Keeps the cursor.

        Raises:
            Error: If a wait, mapping, flag change or reattachment fails.
        """
        self._finish()
        self.synchronize()
        if self._method == .mmap:
            # A selection at EOF may have narrowed the view to zero bytes.
            self._start = 0
            return
        var region = Region(self._fd(), self._size)
        if self._method == .direct:
            _use_page_cache(self._fd())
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
        self._reads = None
        self._spill = None
        self._storage = ArcPointer(region^)
        self._idle = .empty()
        self._slot = 0
        self._start = 0
        self._end = self._size
        self._limit = self._size
        self._method = .mmap

    def _single_upload(self) -> Bool:
        return 0 < self._size <= min(self._width, 8 << 20)

    def attach(
        mut self,
        ctx: DeviceContext[],
        *,
        share: Bool = False,
        overlap: Bool = True,
    ) raises:
        """Binds the source to a device after draining any previous use.

        The default tries to register staging pages and permits a
        pageable copy. A host-addressable mapping can be shared.

        Args:
            ctx: The context for consumer work.
            share: Requires in-place access to the regular windows of
                a nonempty file. Temporary mappings still use copies.
                Defaults to `False`.
            overlap: Allows a second upload stream for long pinned scans.
                Defaults to `True`. Set to `False` to use only `ctx`.

        Raises:
            Error: If a wait, allocation or required sharing fails.
        """
        self._finish()
        self.synchronize()
        self._device = None
        self._allow_overlap = overlap
        self._overlapped = False
        if self._fallback and not self._end and ctx.device().is_host_unified():
            # A mapping avoids readback into the same physical memory pool.
            self.use_mapping()
        var once = self._fallback and self._single_upload() and not share
        comptime if CompilationTarget.is_linux():
            if once:
                # A small scan needs just one upload. Reuse the CPU scan
                # mapping policy and avoid registering pages for one copy.
                self._cached_scan()
            elif (
                self._fallback
                and not self._end
                and not self._ahead
                and (self._method == .uring or self._method == .pread)
                and self._size > self._width >= 2 * _READER_BYTES
                and self._readers == 1
                and self._looks_cached()
            ):
                # Prepare a cached window in parallel while the previous
                # upload runs. Leave cores for the consumer.
                var cores = min(parallelism_level(), num_physical_cores())
                var workers = min(6, cores // 2, self._width // _READER_BYTES)
                if workers >= 2:
                    self._reads = None
                    self._method = .pread
                    self._readers = workers
        self._ensure_staging()
        var n = 0 if once or self._method == .mmap else self._storage[].length
        if self._method == .mmap and self._size and _can_map(ctx):
            # A unified accelerator can read a private mapping in place.
            # Register whole pages, while exposing at most the file length.
            var page = Int(external_call["getpagesize", Int32]())
            if self._size <= Int.max - page:
                n = (self._size + page - 1) & -page
                self._storage = ArcPointer(Region(self._fd(), n, writable=True))
        if n == 0 and share and self._size:
            raise Error("Explicit sharing requires a writable staging window")
        self._device = Binding(ctx, self._storage[].bytes()[:n], share=share)

    def overlaps(self) -> Bool:
        """Reports the upload policy used by the last device scan.

        Returns:
            Whether the scan used a second stream. Resets on `attach`.
        """
        return self._overlapped

    def transfer_kind(self) -> TransferKind:
        """Reports the device transfer method for regular windows.

        Returns:
            The active method, or `.host` without an attached device.
            Temporary mappings always use a copy.
        """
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
        """Selects a window and starts a reusable upload when possible.

        An attached device can cache a pinned window or a small file
        for later calls to `enqueue`. Shared pages need no upload.

        Args:
            pos: Absolute byte offset of a byte in the file.

        Raises:
            Error: If selection or transfer submission fails.
        """
        self.select(pos)
        if self._spill:
            return
        if self._single_upload():
            if self.transfer_kind() == .shared:
                return
        elif self._method == .mmap or self.transfer_kind() != .pinned:
            return
        if case .some({cache = .none}) = self._device:
            var bytes = self.enqueue(self._start, self._end - self._start)
            self._device.value().cache = bytes^

    def enqueue(mut self, pos: Int, count: Int) raises -> DeviceBuffer[.uint8]:
        """Queues a device view of bytes in the selected window.

        Args:
            pos: Absolute byte offset within the selection.
            count: Positive byte count within the body and lookahead.

        Returns:
            A read-only buffer ordered on the attached context.

        Raises:
            Error: If there is no attachment, the range is invalid or
                the transfer cannot be queued.

        Safety:
            MAX does not track the lifetime of the backing pages. Queue
            all uses on the attached context before changing the window.
            Call `synchronize` on this source after the final submission
            to keep the source live through that use.
        """
        if count <= 0 or pos < self._start or count > self._end - pos:
            raise Error("Invalid transfer range")
        var start = pos - self._start
        guard case .some(ref device) = self._device else:
            raise Error("Call attach before enqueue")
        if case .some(ref cache) = device.cache:
            device.pending = True
            return cache.create_sub_buffer[.uint8](start, count)
        # Borrow the backing region independently of the stream state.
        # Only the regular slots belong to the registration.
        if case .some(ref spill) = self._spill:
            return device.enqueue(spill.bytes()[start : start + count], -1)
        var index = self._slot + start
        var src = self._storage[].bytes()[index : index + count]
        return device.enqueue(src, index)

    def synchronize(mut self) raises:
        """Waits for pending device work on this source.

        Submit all uses of each device view before calling this method.
        It does nothing without a pending transfer or shared view.

        Raises:
            Error: If the device wait fails.
        """
        if case .some(ref device) = self._device:
            device.fence()

    def stream(
        mut self, ctx: DeviceContext[], mut consumer: Some[DeviceConsumer]
    ) raises:
        """Scans the whole file like `for_each`, with a stateful consumer.

        Args:
            ctx: The attached context. If there is no attachment, this
                call attaches `ctx` with the default policy.
            consumer: Receives read-only windows up to `window_bytes()`.

        Raises:
            Error: If a different context is attached, attachment fails,
                a read, transfer or wait fails, or the consumer raises.

        Safety:
            Follow the rules of `for_each` in `consume`.
        """

        def deliver(
            ctx: DeviceContext[], window: DeviceWindow
        ) raises {mut consumer}:
            consumer.consume(ctx, window)

        self.for_each(ctx, deliver)

    def for_each(
        mut self,
        ctx: DeviceContext[],
        body: Some[def(DeviceContext[], DeviceWindow) raises -> None],
    ) raises:
        """Scans the whole file from zero and waits for device work.

        Preserves the sequential cursor and any existing transfer policy.
        An empty file makes no callbacks.

        Args:
            ctx: The attached context. If there is no attachment, this
                call attaches `ctx` with the default policy.
            body: Receives the context and a `DeviceWindow` of up to
                `window_bytes()` bytes.

        Raises:
            Error: If a different context is attached, attachment fails,
                a read, transfer or wait fails, or the callback raises.

        Safety:
            Queue every use on `ctx` before returning from `body`. Never
            retain the input buffer or a view of it. Keep host destinations
            alive through this call. The final drain aborts if a wait still
            fails after a retry.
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
        body: Some[def(DeviceContext[], DeviceWindow) raises -> None],
    ) raises:
        guard case .some(ref device) = self._device else:
            raise Error("Call attach before streaming to a device")
        var ctx: DeviceContext[]
        comptime if CAN_BIND:
            ctx = device.ctx.copy()
        else:
            raise Error("No accelerator target")
        var kind = self.transfer_kind()
        var uploads: Optional[_WindowUploads] = None
        var released: Optional[DeviceEvent] = None
        if (
            self._allow_overlap
            and self._size // self._width >= 8
            and kind == .pinned
            and not self._spill
            and not device.pending
            and not device.cache
            and not ctx.device().is_host_unified()
        ):
            # A short scan rarely repays a second stream. Leave an existing
            # selection with cached or outstanding work on its own stream.
            try:
                uploads = _WindowUploads(ctx, self._width)
            except e:
                # No host pages have been submitted yet.
                if not self._reason:
                    self._reason = String(t"Using one upload stream: {e}")
        if not uploads and self._size > self._width:
            try:
                released = ctx.create_event()
            except:
                # The loop can still throttle submissions with a stream wait.
                pass
        self._overlapped = Bool(uploads)
        var failure: Optional[Error] = None
        try:
            if self._single_upload():
                # This one immutable window can serve repeated scans.
                self.prefetch(0)
            var pos = 0
            while pos < self._size:
                if pos:
                    # A mapping can stay selected for the entire file.
                    # Bound queued work even when _select is a no-op.
                    if case .some(ref pair) = uploads:
                        # The next selection can immediately start a disk
                        # read into the previous host slot.
                        if not pair.released:
                            pair.copied.synchronize()
                    elif case .some(ref event) = released:
                        event.synchronize()
                    else:
                        self.synchronize()
                self._select(pos, 1, released=pos != 0)
                var count = min(self._limit - pos, self._width)
                if case .some(ref pair) = uploads:

                    def consume(dst: Bytes) raises {imm}:
                        body(ctx, DeviceWindow(pos, dst))

                    pair.send(ctx, self.view(pos)[:count], consume)
                else:
                    var data = self.enqueue(pos, count)
                    if kind != .shared:
                        if case .some(ref event) = released:
                            ctx.stream().record_event(event)
                    body(ctx, DeviceWindow(pos, data))
                    if kind == .shared:
                        if case .some(ref event) = released:
                            # The kernel still reads the host pages.
                            ctx.stream().record_event(event)
                pos += count
                self.prepare_next()
        except e:
            failure = e^
        if case .some(ref pair) = uploads:
            # Even a failed event submission can leave a copy in flight.
            join_pair(ctx, pair.up, failure^)
        else:
            # A callback can borrow host destinations until this call
            # ends. Apply the same final wait policy on one stream.
            def fence(i: Int) raises {mut self}:
                self.synchronize()

            join_streams(fence, 1, failure^)

    def __deinit__(deinit self):
        """Drains reads and device transfers before releasing storage."""
        # Drop in this order even when a consumer throws or stops early.
        _ = self._reads^
        _ = self._device^
        _ = self._storage^


def _prepare_scan(fd: Int32, mut region: Region) -> Bool:
    """Prepare a large hot mapping before replacing the current slots."""
    var page = Int(external_call["getpagesize", Int32]())
    if not cache_visible(fd, region.length, page):
        return False
    comptime limit = 8
    var workers = max(1, min(limit, parallelism_level()))
    var ready = Array[Bool, limit](fill=False)
    var results = Span(ready)
    var data = region.bytes()
    var width = len(data) // page // workers * page

    def prepare(i: Int) {imm}:
        # Disjoint ranges and one result per worker. The join keeps
        # both the mapping and the result array live throughout.
        var end = len(data) if i + 1 == workers else (i + 1) * width
        # On a narrow CPU allocation leave the page faults to the reader.
        results[i] = prepare_cached(
            data[i * width : end], populate=workers >= 4
        )

    parallelize(prepare, workers, workers)
    return all(results[:workers])


def _read_window(
    fd: Int32, dst: MutSpan[Byte, _], start: Int, readers: Int
) -> Int:
    var count = len(dst)
    var tasks = min(readers, count // _READER_BYTES)
    if tasks <= 1:
        return pread_all(fd, dst, start, count)
    var errors = Array[Int, _MAX_READERS](fill=0)
    var results = Span(errors)

    def read_part(i: Int) {imm}:
        # Disjoint subranges of the selected slot. Join every
        # reader before returning, including when a sibling reports EOF.
        var lo = i * count // tasks
        var n = (i + 1) * count // tasks - lo
        results[i] = pread_all(fd, dst[lo : lo + n], start + lo, n)

    parallelize(read_part, tasks, tasks)
    for result in results[:tasks]:
        if result:
            return result
    return 0

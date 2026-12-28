"""Exact ordered batches over a stable catalogue of regular files."""

from std.ffi import external_call
from std.memory import ArcPointer
from std.sys.info import CompilationTarget

from ._posix import MAX_READ_BYTES, Region, pread_all
from ._reads import OpenFile, Reads
from .method import ReadMethod
from .source import _WindowOrigin


struct Sample(ImplicitlyCopyable):
    """One file by index, or an exact byte range within it."""

    var file: Int
    var offset: Int
    var count: Optional[Int]

    def __init__(out self, file: Int):
        """Request the entire file, including an empty one."""
        self.file = file
        self.offset = 0
        self.count = None

    def __init__(out self, file: Int, offset: Int, count: Int):
        """Request count bytes from offset. A zero count still checks EOF."""
        self.file = file
        self.offset = offset
        self.count = count


@fieldwise_init
struct SampleInfo(TrivialRegisterPassable):
    """One result at bytes[start:start + count], from file at offset."""

    var file: Int
    var offset: Int
    var start: Int
    var count: Int


@fieldwise_init
struct Batch[origin: ImmOrigin](Copyable, Sized):
    """Borrowed contiguous payload and boundaries in request order."""

    var bytes: ImmSpan[Byte, Self.origin]
    var samples: ImmSpan[SampleInfo, Self.origin]

    def __len__(self) -> Int:
        return len(self.samples)

    def __getitem__(self, i: Int) -> ImmSpan[Byte, Self.origin]:
        """Borrow sample i, including a possible empty slice."""
        var part = self.samples[i]
        return self.bytes[part.start : part.start + part.count]


struct _Slot(Movable):
    var storage: ArcPointer[Region]
    var samples: List[SampleInfo]
    var used: Int

    def __init__(out self, capacity: Int) raises:
        self.storage = ArcPointer(Region(-1, capacity))
        self.samples = []
        self.used = 0


@fieldwise_init
struct _Entry(Movable):
    var file: Int
    var handle: OpenFile
    var size: Int
    var generation: UInt64


@fieldwise_init
struct BatchStats(ImplicitlyCopyable, Writable):
    """Cumulative scheduling counts. Bytes exclude direct-I/O padding."""

    var opens: Int
    var reads: Int
    var bytes: Int
    var peak_pending: Int


struct _Engine(Movable):
    """One thread owns the cache and queue, even with multiple consumers."""

    var paths: List[String]
    var method: ReadMethod
    var capacity: Int
    var limit: Int
    var max_open: Int
    var depth: Int
    var files: List[Optional[_Entry]]
    var indices: Dict[Int, Int]
    var victim: Int
    var generation: UInt64
    var queue: Optional[Reads]
    var stats: BatchStats
    var poisoned: Bool

    def __init__(
        out self,
        var paths: List[String],
        method: ReadMethod,
        capacity: Int,
        limit: Int,
        max_open: Int,
        depth: Int,
    ) raises:
        if not 1 <= capacity <= MAX_READ_BYTES:
            raise Error(t"max_bytes must be 1..{MAX_READ_BYTES}")
        if not 1 <= limit <= 1 << 20:
            raise Error("max_samples must be 1..1048576")
        if not 1 <= max_open <= 1 << 20 or not 1 <= depth <= 1024:
            raise Error("max_open must be 1..1048576 and depth 1..1024")
        self.paths = paths^
        self.method = method
        self.capacity = capacity
        self.limit = limit
        self.max_open = max_open
        comptime if CompilationTarget.is_linux():
            # Leave half a low process limit for other files and the ring.
            comptime RLIMIT_NOFILE = Int32(7)
            var limits = Array[UInt64, 2](fill=0)
            if not external_call["getrlimit", Int32](
                RLIMIT_NOFILE, Pointer(to=limits)
            ):
                self.max_open = min(max_open, max(1, Int(limits[0] // 2)))
        self.depth = depth
        self.files = []
        self.indices = {}
        self.victim = 0
        self.generation = 1
        self.queue = None
        self.stats = BatchStats(0, 0, 0, 0)
        self.poisoned = False
        match method:
            case .auto:
                self.method = .pread
            case .uring | .direct:
                self.queue = Reads(direct=method == .direct, depth=depth)
            case .mmap:
                raise Error(
                    "Use FileWindows for mmap or choose pread for packed"
                    " batches"
                )
            case .pread:
                pass

    def drain(mut self) raises:
        """Return all loans, even if an individual read failed."""
        guard case .some(ref queue) = self.queue else:
            return
        var error: Optional[Error] = None
        while queue.pending():
            try:
                var done = queue.wait()
                if not error:
                    if case .some(ref reason) = done.error:
                        var message = String(reason)
                        var loan = done^.into_buffer()
                        error = Error(t"file {loan.file}: {message}")
            except e:
                self.poisoned = True
                raise e^
        self.generation += 1
        if case .some(var failure) = error^:
            raise failure^

    def _open(mut self, file: Int) raises -> Int:
        if case .some(i) = self.indices.get(file):
            return i
        var index = len(self.files)
        if index == self.max_open:
            index = self.victim
            if case .some(ref old) = self.files[index]:
                var key = old.file
                if old.generation == self.generation:
                    self.drain()
                _ = self.indices.pop(key)
                self.files[index] = None
        var handle = OpenFile(self.paths[file], direct=self.method == .direct)
        var size = handle.size()
        self.stats.opens += 1
        var entry = _Entry(file, handle^, size, 0)
        if index == len(self.files):
            self.files.append(entry^)
        else:
            self.files[index] = entry^
            self.victim = (index + 1) % self.max_open
        self.indices[file] = index
        return index

    def _issue(mut self, mut slot: _Slot, requests: ImmSpan[Sample, _]) raises:
        var i = 0
        while i < len(requests):
            var request = requests[i]
            var file = request.file
            if file < 0 or file >= len(self.paths):
                raise Error(t"sample {i}: invalid file index {file}")
            var index: Int
            try:
                index = self._open(file)
            except e:
                raise Error(
                    t"sample {i}, file {file} ({self.paths[file]}): {e}"
                )
            guard case .some(ref entry) = self.files[index] else:
                raise Error("Missing file cache entry")
            var start = slot.used
            var offset = request.offset
            # Merge only exact neighbours in both source and output.
            while i < len(requests):
                var part = requests[i]
                if part.file != file or part.offset != offset + (
                    slot.used - start
                ):
                    break
                var count = part.count.or_else(entry.size)
                if (
                    part.offset < 0
                    or part.offset > entry.size
                    or count < 0
                    or count > entry.size - part.offset
                ):
                    raise Error(
                        t"sample {i}, file {file}: offset {part.offset}, count"
                        t" {count}, size {entry.size}"
                    )
                if count > self.capacity - slot.used:
                    raise Error(
                        t"sample {i}, file {file} needs {count} bytes after"
                        t" {slot.used}, max_bytes={self.capacity}"
                    )
                slot.samples.append(
                    SampleInfo(file, part.offset, slot.used, count)
                )
                slot.used += count
                i += 1
            var n = slot.used - start
            if not n:
                continue
            self.stats.reads += 1
            self.stats.bytes += n
            if case .some(ref queue) = self.queue:
                entry.generation = self.generation
                _ = queue.start(
                    entry.handle,
                    offset,
                    slot.storage,
                    start,
                    n,
                    submit=False,
                    file_index=file,
                )
                self.stats.peak_pending = max(
                    self.stats.peak_pending, queue.pending()
                )
                if queue.pending() >= self.depth and i < len(requests):
                    queue.submit()
                    self.drain()
            else:
                var dst = slot.storage[].bytes()[start : slot.used]
                var rc = pread_all(entry.handle.fd(), dst, offset, n)
                if rc:
                    raise Error(
                        t"file {file}: pread at offset {offset}, count {n},"
                        t" errno {rc}"
                    )
        if case .some(ref queue) = self.queue:
            queue.submit()

    def start(mut self, mut slot: _Slot, requests: ImmSpan[Sample, _]) raises:
        if self.poisoned:
            raise Error("Completion wait failed. Reopen the reader")
        if len(requests) > self.limit:
            raise Error(
                t"{len(requests)} requests exceed max_samples={self.limit}"
            )
        slot.samples.clear()
        slot.used = 0
        try:
            self._issue(slot, requests)
        except e:
            if not self.poisoned:
                self.drain()
            raise e^


struct BatchReader(Movable):
    """Pack whole files and indexed ranges into a reused contiguous buffer.

    File indices refer to the supplied path order. Keep the files stable.
    Use from one thread at a time. A mutating call ends all prior borrows.
    """

    var _io: _Engine
    var _slots: List[_Slot]
    var _current: Int
    var _pending: Bool

    def __init__(
        out self,
        var paths: List[String],
        *,
        method: ReadMethod = .auto,
        max_bytes: Int = 8 << 20,
        max_samples: Int = 4096,
        max_open: Int = 64,
        depth: Int = 32,
    ) raises:
        """Move in the path table. Open files and allocate staging on demand."""
        self._io = _Engine(
            paths^, method, max_bytes, max_samples, max_open, depth
        )
        self._slots = []
        self._current = -1
        self._pending = False

    def method(self) -> ReadMethod:
        """Return the active method."""
        return self._io.method

    def stats(self) -> BatchStats:
        """Return the cumulative counters without resetting them."""
        return self._io.stats

    def max_bytes(self) -> Int:
        """Maximum packed payload of one batch."""
        return self._io.capacity

    def _idle(self) raises:
        if self._pending:
            raise Error(
                "Call finish() or cancel() before requesting another batch"
            )

    def _start(mut self, requests: ImmSpan[Sample, _], index: Int) raises:
        self._idle()
        if index == len(self._slots):
            self._slots.append(_Slot(self._io.capacity))
        self._io.start(self._slots[index], requests)
        self._pending = True

    def submit(mut self, requests: ImmSpan[Sample, _]) raises:
        """Start the next batch. Borrow current() again to work during I/O."""
        self._start(requests, 1 if self._current == 0 else 0)

    def cancel(mut self) raises:
        """Drain and discard the submitted batch. A read error still raises."""
        if self._pending:
            self._pending = False
            self._io.drain()

    def current(self) raises -> Batch[_WindowOrigin[origin_of(self)]]:
        """Borrow the most recently completed batch."""
        if self._current < 0:
            raise Error("No completed batch")
        ref slot = self._slots[self._current]
        comptime origin = _WindowOrigin[origin_of(self)]
        # SAFETY: this slot is complete, never the one being filled. Narrow
        # both borrows to the same reader interior, invalidated on mutation.
        var data = slot.storage[].bytes().unsafe_ptr().unsafe_mut_cast[False]()
        return Batch[origin](
            Span(
                unsafe_ptr=data.unsafe_origin_cast[origin](), length=slot.used
            ),
            Span(
                unsafe_ptr=slot.samples.unsafe_ptr().unsafe_origin_cast[
                    origin
                ](),
                length=len(slot.samples),
            ),
        )

    def finish(
        mut self,
    ) raises -> Batch[_WindowOrigin[ImmOrigin(origin_of(self))]]:
        """Wait for the submitted batch. Never publish an incomplete result."""
        if not self._pending:
            raise Error("Call submit() first")
        self.cancel()
        self._current = 1 if self._current == 0 else 0
        return self.current()

    def read(
        mut self, requests: ImmSpan[Sample, _]
    ) raises -> Batch[_WindowOrigin[ImmOrigin(origin_of(self))]]:
        """Read one bounded batch, reusing a single slot."""
        self._idle()
        self._current = -1
        self._start(requests, 0)
        return self.finish()

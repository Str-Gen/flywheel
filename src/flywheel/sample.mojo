"""Requests, borrowed results and counters for ordered batches."""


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


@fieldwise_init
struct BatchStats(ImplicitlyCopyable, Writable):
    """Cumulative scheduling counts. Bytes exclude direct-I/O padding."""

    var opens: Int
    var reads: Int
    var bytes: Int
    var peak_pending: Int
    var hints: Int
    var mapped_bytes: Int
    var borrowed_bytes: Int
    var hint_bytes: Int

    def _record_hint(mut self, count: Int, *, calls: Int = 1):
        self.hints += calls
        self.hint_bytes += count

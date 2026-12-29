"""Requests, borrowed results and counters for ordered batches."""


struct Sample(ImplicitlyCopyable):
    """A request for one whole file or one exact byte range.

    The reader checks the file and range when it issues the request.
    """

    var file: Int
    """The zero-based index in the reader's path list."""
    var offset: Int
    """The first byte in the file, or zero for a whole file."""
    var count: Optional[Int]
    """The requested byte count, or `None` for a whole file."""

    def __init__(out self, file: Int):
        """Requests an entire file, including an empty one.

        Args:
            file: The zero-based index in the reader's path list.
        """
        self.file = file
        self.offset = 0
        self.count = None

    def __init__(out self, file: Int, offset: Int, count: Int):
        """Requests a range without padding or clipping at EOF.

        Args:
            file: The zero-based index in the reader's path list.
            offset: The first byte to read, starting at zero.
            count: The number of bytes. Zero allows an offset through EOF.
        """
        self.file = file
        self.offset = offset
        self.count = count


@fieldwise_init
struct SampleInfo(TrivialRegisterPassable):
    """A sample's position in both the file and the batch."""

    var file: Int
    """The requested file index."""
    var offset: Int
    """The starting byte in the file."""
    var start: Int
    """The starting byte in the packed batch."""
    var count: Int
    """The exact number of bytes delivered, possibly zero."""


@fieldwise_init
struct Batch[origin: ImmOrigin](Copyable, Sized):
    """Borrowed contiguous bytes and boundaries in request order.

    Copying a batch copies two spans. Use `List(batch[i])` to retain a
    sample beyond the next mutating reader call.

    Parameters:
        origin: The shared lifetime of the bytes and their boundaries.
    """

    var bytes: ImmSpan[Byte, Self.origin]
    """The packed payload, with no gaps between consecutive samples."""
    var samples: ImmSpan[SampleInfo, Self.origin]
    """One entry per request, including duplicates and empty ranges."""

    def __len__(self) -> Int:
        """Counts logical samples.

        Returns:
            The number of requests in this batch.
        """
        return len(self.samples)

    def __getitem__(self, i: Int) -> ImmSpan[Byte, Self.origin]:
        """Borrows one sample without copying its bytes.

        Args:
            i: The zero-based position in request order.

        Returns:
            A possibly empty slice with the batch's lifetime.

        Preconditions:
            The index satisfies `0 <= i < len(self)`.
        """
        var part = self.samples[i]
        return self.bytes[part.start : part.start + part.count]


struct BatchStats(ImplicitlyCopyable, Writable):
    """Cumulative reader counters, including failed and discarded work.

    Byte counts exclude direct I/O padding. Retries can count an interval
    more than once. These counters do not measure physical disk traffic.
    """

    var opens: Int
    """Successful file opens, including the direct alignment probe."""
    var reads: Int
    """Nonempty logical intervals issued after merging adjacent ranges."""
    var bytes: Int
    """Total length of the issued intervals in bytes."""
    var peak_pending: Int
    """The largest number of queued requests awaiting collection."""
    var hints: Int
    """The number of read-ahead hints accepted by the kernel."""
    var mapped_bytes: Int
    """Bytes copied from file mappings into the host slots."""
    var borrowed_bytes: Int
    """Bytes delivered directly from a file mapping to a CPU batch."""
    var hint_bytes: Int
    """Total length of accepted hints, including repeated ranges."""

    def __init__(out self):
        """Starts every counter at zero."""
        self.opens = 0
        self.reads = 0
        self.bytes = 0
        self.peak_pending = 0
        self.hints = 0
        self.mapped_bytes = 0
        self.borrowed_bytes = 0
        self.hint_bytes = 0

    def _record_hint(mut self, count: Int, *, calls: Int = 1):
        self.hints += calls
        self.hint_bytes += count

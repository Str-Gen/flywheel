"""Exact ordered batches over a stable catalogue of regular files."""

from std.ffi import external_call
from std.math import ceildiv
from std.memory import ArcPointer
from std.runtime import parallelism_level
from std.sys.info import CompilationTarget
from std.time import perf_counter_ns

from ._batch_policy import _CachedReads, _DirectReuse, _Scatter
from ._posix import (
    MAX_READ_BYTES,
    RESIDENCY_PAGES,
    CachedFile,
    Region,
    cache_visible,
    file_size,
    hint_pages,
    pread_all,
    resident,
)
from ._reads import OpenFile, Reads, direct_alignment
from .method import ReadMethod
from .sample import Batch, BatchStats, Sample, SampleInfo
from .source import _WindowOrigin


struct _Slot(Movable):
    var storage: ArcPointer[Region]
    var samples: List[SampleInfo]
    var used: Int
    var allow_view: Bool
    var source: Optional[ArcPointer[Region]]
    var start: Int

    def __init__(out self, capacity: Int, *, allow_view: Bool = False) raises:
        self.storage = ArcPointer(Region(-1, capacity))
        self.samples = []
        self.used = 0
        self.allow_view = allow_view
        self.source = None
        self.start = 0


union _Handle(Movable):
    case plain(CachedFile)
    case queued(OpenFile)

    def fd(self) -> Int32:
        match self:
            case .plain(ref f):
                return f.fd()
            case .queued(ref f):
                return f.fd()


@fieldwise_init
struct _Entry(Movable):
    var file: Int
    var handle: _Handle
    var size: Int
    var generation: UInt64

    def evicted(self) -> Int32:
        # A nonnegative location names an open slot. Use the negative
        # half for sizes so repeated passes need no extra catalogue.
        # -1 means probe again, including empty and very large files.
        return Int32(-1 - self.size) if self.size <= Int(Int32.max) else -1


struct _Mapped(Movable):
    """One bounded, read-only source window shared by consecutive reads."""

    var file: Int
    var start: Int
    var region: ArcPointer[Region]

    def __init__(
        out self, entry: _Entry, offset: Int, limit: Int, *, sparse: Bool
    ) raises:
        var page = Int(external_call["getpagesize", Int32]())
        if page <= 0:
            raise Error("Could not determine mapping alignment")
        self.file = entry.file
        self.start = 0 if entry.size <= limit else offset - offset % page
        var region = Region(
            entry.handle.fd(),
            min(entry.size - self.start, limit + offset % page),
            self.start,
        )
        if sparse:
            region.avoid_readahead()
        self.region = ArcPointer(region^)

    def contains(self, file: Int, offset: Int, count: Int) -> Bool:
        return (
            self.file == file
            and offset >= self.start
            and offset - self.start <= self.region[].length - count
        )

    def read(self, offset: Int, dst: MutSpan[Byte, _]):
        var pos = offset - self.start
        dst.copy_from(self.region[].bytes()[pos : pos + len(dst)])


struct _Engine(Movable):
    """One thread owns the cache and queue, even with multiple consumers."""

    var paths: List[String]
    var method: ReadMethod
    var capacity: Int
    var limit: Int
    var max_open: Int
    var depth: Int
    var files: List[Optional[_Entry]]
    var locations: List[Int32]
    var victim: Int
    var generation: UInt64
    var queue: Optional[Reads]
    var mapping: Optional[_Mapped]
    var map_limit: Int
    var stats: BatchStats
    var poisoned: Bool
    var automatic: Bool
    var probe_in: Int
    var next_file: Int
    var next_offset: Int
    var confirm_hot: Bool
    var advise: Bool
    var alignment: Int
    var fallback: Optional[String]
    var retry: Bool
    var order: List[Int]
    var cached: _CachedReads
    var scatter: Optional[_Scatter]
    var reuse: Optional[_DirectReuse]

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
        # A POSIX open would otherwise silently read the prefix. Validate
        # once, before any synchronous or queued open of a catalogue path.
        for i in range(len(paths)):
            if "\x00" in paths[i]:
                raise Error(t"file {i}: path contains a NUL byte")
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
        self.max_open = min(self.max_open, len(self.paths))
        self.files = List[Optional[_Entry]](
            length=self.max_open, fill_with=lambda i: Optional[_Entry]()
        )
        # One small inverse index when the catalogue cannot fit. A Dict
        # of open files would allocate repeatedly under heavy eviction.
        self.locations = List[Int32](
            length=len(self.paths) if len(self.paths) > self.max_open else 0,
            fill=-1,
        )
        self.victim = 0
        self.generation = 1
        self.queue = None
        self.mapping = None
        # Match the cacheable scan horizon of FileWindows. This mapping
        # covers file pages, not an additional anonymous staging area.
        self.map_limit = max(capacity, min(32 * capacity, 256 << 20))
        self.stats = BatchStats(0, 0, 0, 0, 0, 0, 0, 0)
        self.poisoned = False
        self.automatic = method == .auto and CompilationTarget.is_linux()
        self.probe_in = 0
        self.next_file = -1
        self.next_offset = 0
        self.confirm_hot = False
        self.advise = False
        self.alignment = 0
        self.fallback = None
        self.order = []
        self.cached = _CachedReads()
        self.scatter = None
        self.reuse = _DirectReuse() if self.automatic else None
        self.retry = False
        match method:
            case .auto:
                self.method = .pread
            case .uring | .direct:
                self.queue = Reads(direct=method == .direct, depth=depth)
            case .mmap | .pread:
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
            self.retry = True
            raise failure^

    def _victim(mut self) raises -> Int:
        # Skip live handles. Only a full set of queued files can force a
        # drain. Advancing the cursor avoids rescanning a busy prefix.
        for _ in range(self.max_open):
            var index = self.victim
            self.victim = (index + 1) % self.max_open
            if case .some(ref old) = self.files[index]:
                if old.generation == self.generation:
                    continue
            return index
        self.drain()
        return self.victim

    def _new_entry(mut self, file: Int, known: Int) raises -> _Entry:
        # Elsewhere OpenFile already holds a plain standard file handle.
        comptime if CompilationTarget.is_linux():
            if self.method == .pread or self.method == .mmap:
                var plain = CachedFile(self.paths[file])
                var size = known if known else plain.size()
                return _Entry(file, .plain(plain^), size, 0)
        var handle = OpenFile(self.paths[file], direct=self.method == .direct)
        var size = known if known else handle.size()
        return _Entry(file, .queued(handle^), size, 0)

    def _open(mut self, file: Int) raises -> Int:
        var rotating = len(self.locations) != 0
        var index: Int
        var known = 0
        if rotating:
            index = Int(self.locations[file])
            if index >= 0:
                return index
            known = -1 - index
            index = self._victim()
        else:
            index = file
        if case .some(ref old) = self.files[index]:
            if old.file == file:
                return index
            if rotating:
                self.locations[old.file] = old.evicted()
            if case .some(ref mapped) = self.mapping:
                if mapped.file == old.file:
                    self.mapping = None
            self.files[index] = None
        self.files[index] = self._new_entry(file, known)
        self.stats.opens += 1
        if rotating:
            self.locations[file] = Int32(index)
        return index

    def _switch(mut self, method: ReadMethod) raises:
        # Only between batches or after a complete drain. A direct handle
        # must never reach the ordinary pread path.
        if self.method == method:
            return
        self.mapping = None
        self.scatter = None
        if not self.queue and (method == .pread or method == .mmap):
            self.method = method
            return
        for i in range(len(self.files)):
            if case .some(ref old) = self.files[i]:
                if len(self.locations):
                    self.locations[old.file] = old.evicted()
                self.files[i] = None
        self.queue = None
        self.method = .pread
        if method == .uring or method == .direct:
            self.queue = Reads(direct=method == .direct, depth=self.depth)
        self.method = method

    def _cold(
        mut self,
        requests: ImmSpan[Sample, _],
        n: Int,
        *,
        allow_scatter: Bool = False,
    ) raises -> ReadMethod:
        var first = requests[0]
        if not first.count:
            if n <= 4096:
                # Avoid one shared file allocation per small file.
                self.advise = True
                return .pread
            return .direct
        if len(requests) < 2:
            return .direct if n > 4096 else .uring
        var second = requests[1]
        var same = second.file == first.file
        var adjacent = same and second.offset == first.offset + n
        if adjacent:
            # Estimate the first merged read, up to one direct piece.
            # Short sequential runs benefit from buffered readahead.
            var merged = n
            for r in requests[1:]:
                if merged >= 512 << 10:
                    break
                if (
                    r.file != first.file
                    or r.offset < first.offset
                    or r.offset - first.offset != merged
                ):
                    break
                guard case .some(count) = r.count else:
                    break
                if count < 0 or count > self.capacity - merged:
                    break
                merged += count
            if merged < 512 << 10:
                return .pread
        # Sample the first cold shard once. The dependency still enforces
        # each file's actual constraints on every direct read.
        if not self.alignment:
            self.alignment = direct_alignment(self.paths[first.file])
            self.stats.opens += 1
        if (
            n >= 4096
            and same
            and second.count.or_else(0) == n
            and second.offset >= 0
            and abs(second.offset - first.offset) > 2 * n
        ):
            if (
                self.alignment >= _Scatter.PAGE
                and not (first.offset | second.offset) % self.alignment
            ):
                if n == _Scatter.PAGE:
                    return .uring
                if (
                    allow_scatter
                    and self.alignment == _Scatter.PAGE
                    and n == 2 * _Scatter.PAGE
                    and self.depth >= 32
                ):
                    self.advise = True
                    return .uring
            # Sparse fixed records can waste many pages of readahead.
            return .direct
        if same and not adjacent and n <= 12288:
            # Hints can overlap dispersed reads, but their cost dominates
            # for many sub-KiB records sharing the same pages.
            self.advise = (self.alignment < 4096 and n > 1024) or (
                n > 4096 and len(requests) < self.depth
            )
            return .uring
        if self.alignment >= 4096:
            # Short metadata ranges can misalign every following output
            # even when the first two files contain aligned frames.
            var combined = 0
            for r in requests[: min(8, len(requests))]:
                combined |= r.offset | r.count.or_else(0)
            if combined % self.alignment:
                # Page-sized padding and bounce copies can cost more than
                # the page cache. Merged runs need only a single pread.
                return .pread if adjacent else .uring
            if adjacent:
                # Prefer buffered readahead to a single direct request
                # when the filesystem works in page-sized blocks.
                return .uring
        return .direct if adjacent or n > 4096 else .uring

    def _prefix(
        self, requests: ImmSpan[Sample, _], size: Int
    ) -> Tuple[Int, Int, Int]:
        # Count independent reads in a bounded prefix. Two distant
        # records can be followed by one long contiguous run.
        var end = -1
        var jobs = 0
        var low = size
        var high = 0
        for r in requests[: min(64, len(requests))]:
            var n = r.count.or_else(size)
            if r.file != 0 or r.offset < 0 or not 0 < n <= size - r.offset:
                return 0, 0, 0
            if r.offset != end:
                jobs += 1
            end = r.offset + n
            low = min(low, r.offset)
            high = max(high, end)
        return min(jobs, self.depth), low, high

    def _shuffle_hints(
        self, requests: ImmSpan[Sample, _], n: Int, size: Int
    ) -> Bool:
        # A cold shard can fit in one slot yet take many small groups.
        # Avoid opening a queue just for those groups. Also check for a
        # misleading adjacent pair at the start of a larger shuffle.
        var short = (
            8 <= len(requests) <= min(32, self.depth)
            and n >= 16384
            and size <= min(self.capacity, 8 << 20)
            # Aligned records already get a bounded buffered trial
            # before direct I/O. Preserve its early switch.
            and (requests[0].offset | n) % _DirectReuse.BLOCK != 0
        )
        if not short and requests[1].offset != requests[0].offset + n:
            return False
        var jobs, low, high = self._prefix(requests, size)
        var count = min(64, len(requests))
        if jobs < 3 or 2 * jobs < count:
            return False
        # Leave local swaps and short strides to kernel readahead.
        # A compact shard has n <= 128 KiB.
        return (n >= _Scatter.PAGE and high - low > 2 * count * n) or (
            _Scatter.dispersed(requests, size)
        )

    def _cached_pages(self, fd: Int32, offset: Int, end: Int) -> Optional[Bool]:
        # Auto maps only a single shard that fits in one window.
        if case .some(ref mapped) = self.mapping:
            if len(self.paths) == 1 and mapped.start == 0:
                return resident(mapped.region[], offset, end)
        return resident(fd, offset, end)

    def _hot_subset(
        self, fd: Int32, size: Int, requests: ImmSpan[Sample, _]
    ) -> Bool:
        # A sampler can repeatedly visit the same subset without ever
        # reading the pages between records. Probe up to eight intervals.
        var count = min(64, len(requests))
        if count < 8:
            return False
        for i in range(8):
            var r = requests[i * (count - 1) // 7]
            var n = r.count.or_else(0)
            if r.file != 0 or r.offset < 0 or not 0 < n <= size - r.offset:
                return False
            var pages = self._cached_pages(fd, r.offset, r.offset + n)
            if not pages.or_else(False):
                return False
        return True

    def _hot_shard(
        mut self,
        requests: ImmSpan[Sample, _],
        fd: Int32,
        size: Int,
        n: Int,
        overlap: Bool,
        *,
        subset: Bool,
    ) -> ReadMethod:
        var runs, low, high = self._prefix(requests, size)
        var compare = overlap and n > 16384
        if (
            compare
            and runs > 32
            and n <= 65536
            and size > self.capacity
            and self.cached.budget() >= 8
        ):
            # Enough independent work for lookahead from the first
            # batch. Avoid building a mapping only to discard it.
            return .uring
        # A cached header or final page can satisfy the first probe even
        # when every distant range still needs a disk read.
        var page = Int(external_call["getpagesize", Int32]())
        if not runs or page <= 0:
            return .pread
        var start = requests[0].offset
        start -= start % page
        var end = start + (page if subset else RESIDENCY_PAGES * page)
        var middle = requests[min(len(requests), 64) // 2].offset
        var until = 0
        var last = high - 1
        if case .some(ref history) = self.scatter:
            # A few hinted areas can satisfy every single-page probe
            # while leaving expensive faults between them. Sample the
            # neighbourhoods inside the requested range as well.
            if (
                not subset
                and 0 < history.hinted < size - _Scatter.BLOCK
                and not self._hot_subset(fd, size, requests)
            ):
                until = high
                last = max(low, high - RESIDENCY_PAGES * page)
        if (
            (self.method != .mmap and not cache_visible(fd, size, page))
            or (
                low < start
                and not self._cached_pages(fd, low, until).or_else(False)
            )
            or (
                high > end
                and not self._cached_pages(fd, last, until).or_else(False)
            )
            or (
                not start <= middle < end
                and not self._cached_pages(fd, middle, until).or_else(False)
            )
        ):
            return .uring if runs > 1 else .pread
        if compare and runs >= 8 and self.stats.mapped_bytes >= size:
            # For small groups and large records, initial faults
            # can dominate a short synchronous trial.
            return self.cached.choose(.mmap)
        if self.method != .mmap:
            # Recheck the next group. A short header often precedes a
            # change in locality.
            self.probe_in = 0
        elif not compare:
            self.probe_in = 127
        return .mmap

    def _revisit(mut self, requests: ImmSpan[Sample, _]) raises -> Bool:
        guard case .some(ref history) = self.reuse else:
            return False
        if not history.repeated(requests):
            return False
        if self.method != .direct:
            # Check even a short cycle for cache hits or eviction.
            self.probe_in = 0
            return False
        # Check a page we actually read through the cache. Eviction or
        # pressure can make a whole buffered pass unprofitable.
        var first = history.first
        history.start_buffering()
        var kept = False
        try:
            var index = self._open(first.file)
            if case .some(ref entry) = self.files[index]:
                kept = resident(entry.handle.fd(), first.offset).or_else(False)
        except:
            pass
        if not kept:
            self.reuse = None
            return False
        self.cached.measuring = False
        self.advise = True
        self.probe_in = 31
        self._switch(.pread)
        return True

    def _direct_method(
        mut self,
        requests: ImmSpan[Sample, _],
        index: Int,
        n: Int,
        *,
        scattered_shard: Bool,
    ) -> ReadMethod:
        """Decide whether a cold direct candidate should use the cache."""
        guard case .some(ref history) = self.reuse else:
            return .direct
        guard case .some(ref entry) = self.files[index] else:
            return .direct
        var first = requests[0]
        if history.buffered:
            if Bool(history.first.count) == Bool(first.count):
                if not history.seen(first):
                    self.advise = True
                    return .pread
                # The neighbourhood can be cold between sparse ranges.
                if first.count and resident(
                    entry.handle.fd(), first.offset
                ).or_else(False):
                    return .pread
            # The layout changed or a buffered page was lost.
            self.reuse = None
            return .direct
        # Buffering the first group of large loose files can cost
        # several direct batches before we see any reuse.
        if (
            self.depth >= 4
            and len(requests) >= 4
            and 4096 <= n <= 131072
            and (scattered_shard or (not first.count and self.max_open >= 4))
        ):
            var count = len(self.paths)
            if first.count:
                count = ceildiv(entry.size, _DirectReuse.BLOCK)
            if history.track(first, count):
                # Keep the first group in cache so a revisit can check
                # for eviction. A short shuffle within one shard can loop
                # before direct I/O pays for opening a second handle.
                self.probe_in = 0
                # With a partial page, buffering can read more bytes
                # than a sector-aligned direct request.
                if (
                    scattered_shard
                    and not (first.offset | n) % _DirectReuse.BLOCK
                ):
                    # Estimate from the first range. Limit the cost of
                    # synchronous hints by both bytes and request count.
                    var slot = min(self.capacity, 8 << 20)
                    var budget = slot // 2
                    if self.alignment >= _DirectReuse.BLOCK:
                        budget = 2 * slot
                    var samples = min(256, budget // n)
                    var groups = min(8, samples // len(requests))
                    self.probe_in = max(0, groups - 1)
                self.advise = True
                return .pread
        return .direct

    def _choose(mut self, requests: ImmSpan[Sample, _], overlap: Bool) raises:
        if not len(requests):
            return
        # A sampler may hand us a sequential scan one record at a time.
        # Let buffered readahead combine the short reads across calls.
        if (
            len(requests) == 1
            and self.next_file == requests[0].file
            and self.next_offset == requests[0].offset
            and 0 < requests[0].count.or_else(0) < 256 << 10
        ):
            self.cached.measuring = False
            self.advise = False
            self.probe_in = 0
            self._switch(.pread)
            return
        if self.method == .direct or self.advise:
            if self._revisit(requests):
                return
        if self.probe_in:
            self.probe_in -= 1
            return
        self.cached.measuring = False
        var first = requests[0]
        if first.file < 0 or first.file >= len(self.paths):
            return
        var index: Int
        try:
            index = self._open(first.file)
        except:
            # Report input errors with sample identity in _issue.
            return
        guard case .some(ref entry) = self.files[index] else:
            return
        var n = first.count.or_else(entry.size)
        if (
            first.offset < 0
            or first.offset >= entry.size
            or n <= 0
            or n > entry.size - first.offset
            or n > self.capacity
        ):
            return
        self.probe_in = 31
        if len(requests) < 4 and n < (65536 if len(requests) == 1 else 32768):
            return
        var separate = len(requests) >= 8
        if separate:
            if first.count:
                var second = requests[1]
                separate = second.file != first.file or (
                    second.offset != first.offset + n
                )
            else:
                separate = len(self.paths) > self.max_open
        var compact = (
            len(requests) >= 4
            and first.count
            and len(self.paths) == 1
            and n <= 131072
            and entry.size <= self.map_limit
        )
        # A previous buffered range may have pulled just this page in.
        # Check its neighbourhood before treating the shard as cached.
        var check_more = self.method != .pread or self.advise or compact
        var end = entry.size if check_more and first.count else 0
        guard case .some(hot) = self._cached_pages(
            entry.handle.fd(), first.offset, end
        ) else:
            return
        var size = entry.size
        var shuffle = (
            not hot and compact and self._shuffle_hints(requests, n, size)
        )
        var subset = (
            not hot
            and self.automatic
            and compact
            and (separate or shuffle)
            and self._hot_subset(entry.handle.fd(), size, requests)
        )
        var cached = hot or subset
        if self.fallback:
            self.advise = not cached
            if cached and compact and self.automatic:
                # The ring is unavailable. Reuse the normal file and
                # range checks without starting another queue trial.
                var method = self._hot_shard(
                    requests,
                    entry.handle.fd(),
                    size,
                    n,
                    overlap=False,
                    subset=subset,
                )
                if method == .mmap:
                    self._switch(.mmap)
                    return
                # A warm header can hide scattered cold pages.
                self.advise = method == .uring
            self._switch(.pread)
            return
        self.advise = False
        var choice = ReadMethod.mmap if compact else ReadMethod.pread
        var scatter = (
            not hot
            and compact
            and separate
            and self.depth >= 16
            and len(requests) >= 32
            and 256 <= n <= 3 * _Scatter.PAGE
            and self.capacity >= _Scatter.BLOCK
            and 4 << 20 <= size <= 256 << 20
            and external_call["getpagesize", Int32]() == _Scatter.PAGE
        )
        if not cached and shuffle:
            # Reuse the direct-read history to check even a short
            # loop for cached requests before the next periodic probe.
            if len(requests) >= 8:
                if case .some(ref history) = self.reuse:
                    _ = history.track(first, ceildiv(size, _DirectReuse.BLOCK))
            self.advise = True
            choice = .pread
        elif not cached:
            choice = self._cold(requests, n, allow_scatter=scatter)
            if choice == .direct:
                choice = self._direct_method(
                    requests, index, n, scattered_shard=compact and separate
                )
            self.confirm_hot = choice == .uring and not compact
        elif self.confirm_hot and not compact and self.method == .uring:
            # One hot range near the end of a cold pass can otherwise
            # switch the next pass to synchronous reads. A buffered ring
            # benefits from the cache too. Wait for a second observation.
            self.confirm_hot = False
            return
        elif compact:
            choice = self._hot_shard(
                requests, entry.handle.fd(), size, n, overlap, subset=subset
            )
        elif (
            separate
            and self.depth >= 4
            and n >= (1024 if first.count else 16384)
        ):
            choice = self.cached.choose(choice)
        self._switch(choice)
        if (
            scatter
            and choice == .uring
            and not self.scatter
            and (
                self.alignment == _Scatter.PAGE
                or (
                    0 < self.alignment < _Scatter.PAGE
                    and n <= 1024
                    and _Scatter.dispersed(requests, size)
                )
            )
        ):
            self.scatter = _Scatter(
                size, subpage=self.alignment < _Scatter.PAGE
            )
            self.advise = self.advise or n <= _Scatter.PAGE

    def _fallback(mut self, reason: Error) raises:
        # A failed queue rules out queued methods for this reader. Keep
        # mapping eligible until a mapping itself fails.
        self.automatic = self.automatic and self.method != .mmap
        self._switch(.pread)
        self.probe_in = 0
        self.reuse = None
        self.advise = not self.cached.measuring
        self.cached.measuring = False
        self.fallback = String(reason)
        self.retry = False

    def finish(mut self, mut slot: _Slot) raises:
        var t = perf_counter_ns() if self.cached.measuring else 0
        try:
            self.drain()
        except e:
            if not self.automatic or self.poisoned or not self.retry:
                raise e^
            self._fallback(e)
            # An individual completion may have written a partial range.
            # Replay the exact plan only after all loans have returned.
            var again = [
                Sample(s.file, s.offset, s.count) for s in slot.samples
            ]
            slot.samples.clear()
            slot.used = 0
            self._issue(slot, again)
        self.next_file = -1
        if self.automatic and len(slot.samples) == 1 and slot.used:
            ref sample = slot.samples[0]
            self.next_file = sample.file
            self.next_offset = sample.offset + sample.count
        if self.cached.measuring:
            # Exclude arbitrary delays between manual submit and finish.
            var ns = self.cached.submit_ns + perf_counter_ns() - t
            if self.cached.observe(slot.used, ns):
                self.probe_in = 0

    def _needs_hints(self, requests: ImmSpan[Sample, _]) -> Bool:
        if not self.advise or self.depth < 2 or len(requests) < 2:
            return False
        if not self.fallback:
            return True
        # Without a ring, let the kernel grow its own readahead window
        # for a scan. Check up to two returns to the first file. A single
        # close pair can occur by chance in a shuffle.
        var first = requests[0]
        guard case .some(n) = first.count else:
            return True
        if not 0 < n <= self.capacity or first.offset < 0:
            return False
        var previous = first.offset
        var nearby = False
        for r in requests[1 : min(self.depth, len(requests))]:
            if r.file == first.file:
                if r.offset < previous or r.offset - previous > 2 * n:
                    return True
                if nearby:
                    return False
                nearby = True
                previous = r.offset
        return not nearby

    def _group(
        mut self, mut slot: _Slot, requests: ImmSpan[Sample, _], hints: Bool
    ) -> Bool:
        # Exact sizes give final destinations before any opens. Order
        # read-ahead hints and group shards competing for file slots.
        if len(requests) < 4 or (
            len(self.paths) <= self.max_open and not hints
        ):
            return False
        self.order.clear()
        var used = 0
        for i in range(len(requests)):
            var r = requests[i]
            guard case .some(n) = r.count else:
                return False
            if n < 0 or n > self.capacity - used:
                return False
            used += n
            self.order.append(i)
        sort(
            Span(self.order),
            lambda i, j: (requests[i].file, requests[i].offset)
            < (requests[j].file, requests[j].offset),
        )
        for r in requests:
            var count = r.count.or_else(0)
            slot.samples.append(SampleInfo(r.file, r.offset, slot.used, count))
            slot.used += count
        return True

    def _advise(
        mut self,
        requests: ImmSpan[Sample, _],
        start: Int,
        used: Int,
        grouped: Bool,
        *,
        skip: Int = 0,
    ) -> Int:
        # Ask Linux to cache this group before the actual reads. No
        # userspace storage is lent. Failure costs only overlap.
        if case .some(ref queue) = self.queue:
            # Don't evict any live file or hide a prior completion error.
            if queue.pending():
                return len(requests)
        var limit = min(len(requests), start + self.depth)
        if len(self.locations):
            limit = min(limit, start + self.max_open)
        if limit - start < 2:
            return limit
        if (
            grouped
            and self.scatter
            and self.alignment == _Scatter.PAGE
            and limit - start >= 32
            and parallelism_level() >= 2
        ):
            # A scatter history is specific to one shard. Leave the first
            # open on the ordinary path, then split the sorted ranges.
            if case .some(ref entry) = self.files[0]:
                _Scatter.hint_ranges(
                    entry.handle.fd(),
                    entry.size,
                    requests,
                    Span(self.order)[start:limit],
                    self.stats,
                )
                return limit
        var left = self.capacity if grouped else self.capacity - used
        for i in range(start, limit):
            var r = requests[self.order[i] if grouped else i]
            if r.file < 0 or r.file >= len(self.paths) or r.offset < 0:
                break
            var index: Int
            try:
                index = self._open(r.file)
            except:
                # The ordinary path reports errors with sample identity.
                break
            guard case .some(ref f) = self.files[index] else:
                break
            var n = r.count.or_else(f.size)
            if n < 0 or n > left or n > f.size - r.offset:
                break
            if not n:
                continue
            left -= n
            # A previously hinted prefix still counts against max_bytes.
            if i >= skip and hint_pages(f.handle.fd(), r.offset, n):
                self.stats._record_hint(n)
        return limit

    def _hint_whole(
        mut self, requests: ImmSpan[Sample, _], after: Int, *, skip: Int = 0
    ) -> Bool:
        if (
            len(requests) > self.limit
            or not 2 <= len(requests) <= min(self.depth, self.max_open) - after
        ):
            return False
        for r in requests:
            if r.count:
                return False
        _ = self._advise(requests, 0, 0, False, skip=skip)
        return True

    def _may_hint_next(self) -> Bool:
        # A repeat in the group in progress can itself trigger a cache
        # probe. Leave that observation unbiased too.
        if case .some(ref history) = self.reuse:
            if len(history.bits):
                return False
        return self.probe_in > 0

    def hint_files(
        mut self,
        requests: ImmSpan[Sample, _],
        *,
        after: Int = 0,
        skip: Int = 0,
    ) -> Bool:
        """Start a whole group in the page cache without borrowing a slot.

        Include the preceding group in both budgets. Never warm a file
        that the next decision will probe for page residency. A CPU
        callback loop can have already hinted a prefix of this group.
        """
        comptime if CompilationTarget.is_linux():
            if (
                self.method == .pread
                and (not after or self._may_hint_next())
                and self._needs_hints(requests)
            ):
                return self._hint_whole(requests, after, skip=skip)
        return False

    def hint_prefix(
        mut self,
        requests: ImmSpan[Sample, _],
        following: ImmSpan[Sample, _],
        hinted: Int,
    ) -> Tuple[Bool, Int, Int]:
        """Return current coverage and the next prefix before and after I/O."""
        var n = len(requests)
        if hinted < n and not self.hint_files(requests, skip=hinted):
            return False, 0, 0
        if not 2 <= len(following) <= n or not self._may_hint_next():
            return True, 0, 0
        # A mixed group will use its own hint order. Don't advise a
        # leading run of whole files twice.
        for r in following:
            if r.count:
                return True, 0, 0
        # Opening a full second group at once can double a callback's
        # wait. Before reading, use only spare depth and file handles.
        var early = min(
            len(following),
            min(self.depth, self.max_open) - n,
            hinted + max(2, n // 4),
        )
        if early >= 2:
            _ = self._advise(following[:early], 0, 0, False)
        else:
            early = 0
        # Once the current reads finish, even a full group frees up
        # its budget. Grow more slowly here since these opens cannot
        # overlap the current reads.
        var lead = min(len(following), hinted + max(2, n // 8))
        return True, early, max(early, lead)

    def hint_following(mut self, requests: ImmSpan[Sample, _]):
        """Hint one caller-supplied group after completing the current one."""
        comptime if CompilationTarget.is_linux():
            # Only on permanent fallback. An interleaved feed can observe
            # a hit from its own earlier hints while the other feed is
            # still cold. The caller knows which group it will need next.
            if self.fallback and self.method == .pread:
                _ = self._hint_whole(requests, 0)

    def _open_sample(mut self, sample: Int, file: Int) raises -> Int:
        if file < 0 or file >= len(self.paths):
            raise Error(t"sample {sample}: invalid file index {file}")
        try:
            return self._open(file)
        except e:
            # Eviction can force an earlier completion. Keep its file
            # identity and retry decision, even on a buffered queue.
            if self.retry or self.poisoned:
                raise e^
            self.retry = self.method == .direct
            raise Error(
                t"sample {sample}, file {file} ({self.paths[file]}): {e}"
            )

    def _merge(
        self,
        mut slot: _Slot,
        requests: ImmSpan[Sample, _],
        mut at: Int,
        first: Int,
        size: Int,
        *,
        grouped: Bool,
    ) raises -> SampleInfo:
        """Consume one contiguous run, preserving every sample boundary."""
        var file = requests[first].file
        var start = slot.samples[first].start if grouped else slot.used
        var n = 0
        var offset = requests[first].offset
        # Merge only exact neighbours in both source and output.
        while at < len(requests):
            var i = self.order[at] if grouped else at
            ref part = requests[i]
            if part.file != file or part.offset != offset + n:
                break
            if grouped and slot.samples[i].start != start + n:
                break
            var count = part.count.or_else(size)
            if (
                part.offset < 0
                or part.offset > size
                or count < 0
                or count > size - part.offset
            ):
                raise Error(
                    t"sample {i}, file {file}: offset {part.offset}, count"
                    t" {count}, size {size}"
                )
            if not grouped:
                if count > self.capacity - slot.used:
                    raise Error(
                        t"sample {i}, file {file} needs {count} bytes after"
                        t" {slot.used}, max_bytes={self.capacity}"
                    )
                slot.samples.append(
                    SampleInfo(file, part.offset, slot.used, count)
                )
                slot.used += count
            n += count
            at += 1
        return SampleInfo(file, offset, start, n)

    def _issue(
        mut self,
        mut slot: _Slot,
        requests: ImmSpan[Sample, _],
        *,
        hinted: Bool = False,
    ) raises:
        var hints = not hinted and self._needs_hints(requests)
        var grouped = self._group(slot, requests, hints)
        var at = 0
        # A run of requests on the same shard shares an open file.
        # Only a new open, including one for a hint, can evict it.
        var current = -1
        var index = -1
        var checked = -1
        var advised = 0 if hints else len(requests)
        while at < len(requests):
            comptime if CompilationTarget.is_linux():
                if at >= advised:
                    advised = self._advise(requests, at, slot.used, grouped)
                    index = -1
            var i = self.order[at] if grouped else at
            var file = requests[i].file
            if file != current or index < 0:
                index = self._open_sample(i, file)
                current = file
            guard case .some(ref entry) = self.files[index] else:
                raise Error("Missing file cache entry")
            var run = self._merge(
                slot, requests, at, i, entry.size, grouped=grouped
            )
            var n = run.count
            var offset = run.offset
            if not n:
                continue
            self.stats.reads += 1
            self.stats.bytes += n
            if case .some(ref queue) = self.queue:
                entry.generation = self.generation
                guard case .queued(ref handle) = entry.handle else:
                    raise Error("Expected a queue-owned file")
                _ = queue.start(
                    handle,
                    offset,
                    slot.storage,
                    run.start,
                    n,
                    submit=False,
                    file_index=file,
                )
                self.stats.peak_pending = max(
                    self.stats.peak_pending, queue.pending()
                )
                if queue.pending() >= self.depth and at < len(requests):
                    queue.submit()
                    self.drain()
            elif self.method == .mmap:
                # Files must stay stable. Catch truncation between batches
                # before touching a retained mapping, including on a hit.
                if file != checked or not self.mapping:
                    if file_size(entry.handle.fd()) != entry.size:
                        raise Error(
                            t"file {file}: size changed before mapped read at"
                            t" offset {offset}, count {n}"
                        )
                    checked = file
                var hit = False
                if case .some(ref window) = self.mapping:
                    hit = window.contains(file, offset, n)
                if not hit:
                    self.mapping = None
                    try:
                        self.mapping = _Mapped(
                            entry,
                            offset,
                            self.map_limit,
                            sparse=self.automatic and at < len(requests),
                        )
                    except e:
                        self.retry = True
                        raise Error(
                            t"file {file}: mapping at {offset}, count {n}: {e}"
                        )
                guard case .some(ref mapped) = self.mapping else:
                    raise Error("Missing file mapping")
                if slot.allow_view and at == len(requests) and n == slot.used:
                    # The complete CPU batch is one interval. The next
                    # submit can evict this mapping before current() ends.
                    slot.source = mapped.region.copy()
                    slot.start = offset - mapped.start
                    self.stats.borrowed_bytes += n
                else:
                    mapped.read(
                        offset,
                        slot.storage[].bytes()[run.start : run.start + n],
                    )
                    self.stats.mapped_bytes += n
            else:
                var dst = slot.storage[].bytes()[run.start : run.start + n]
                var rc = pread_all(entry.handle.fd(), dst, offset, n)
                if rc:
                    raise Error(
                        t"file {file}: pread at offset {offset}, count {n},"
                        t" errno {rc}"
                    )
        if case .some(ref queue) = self.queue:
            queue.submit()

    def _warm_shard(mut self, samples: ImmSpan[SampleInfo, _], remaining: Int):
        """Check for a dense shuffle while the queue reads this group."""
        guard case .some(ref history) = self.scatter else:
            return
        guard case .some(ref f) = self.files[0] else:
            return
        var groups = history.groups
        if history.hint(
            f.handle.fd(), f.size, samples, self.capacity, self.stats, remaining
        ):
            # Even one unhinted full area can leave many random faults
            # after a switch to mapping. A short tail may never qualify.
            var left = history.size - history.hinted
            self.probe_in = 2 if left < _Scatter.BLOCK else 31
        if history.groups == groups:
            # The first repeat can mean a small working set. Check once
            # when we stop issuing exact hints, before widening any.
            if self.advise and 0 < groups <= _Scatter.EARLY_GROUPS:
                self.probe_in = 0
            self.advise = False
        elif history.subpage and history.hinted:
            self.advise = False

    def plan(
        mut self,
        requests: ImmSpan[Sample, _],
        *,
        overlap: Bool = False,
    ) raises:
        """Check the group and select its method before acquiring a slot."""
        if self.poisoned:
            raise Error("Completion wait failed. Reopen the reader")
        if len(requests) > self.limit:
            raise Error(
                t"{len(requests)} requests exceed max_samples={self.limit}"
            )
        self.retry = False
        if self.automatic or self.fallback:
            try:
                self._choose(requests, overlap)
            except e:
                self._fallback(e)

    def start(
        mut self,
        mut slot: _Slot,
        requests: ImmSpan[Sample, _],
        *,
        hinted: Bool = False,
        remaining: Int = Int.max,
    ) raises:
        """Issue the planned group once its destination is writable."""
        slot.samples.clear()
        slot.used = 0
        slot.start = 0
        var t = perf_counter_ns() if self.cached.measuring else 0
        try:
            self._issue(slot, requests, hinted=hinted)
        except e:
            if self.poisoned:
                raise e^
            self.drain()
            if not self.automatic or not self.retry:
                raise e^
            self._fallback(e)
            slot.samples.clear()
            slot.used = 0
            self._issue(slot, requests)
        self._warm_shard(slot.samples, remaining)
        if self.method == .direct or self.advise:
            if case .some(ref history) = self.reuse:
                history.mark(slot.samples)
        if self.cached.measuring:
            self.cached.submit_ns = perf_counter_ns() - t


struct BatchReader(Movable):
    """Delivers ordered batches of whole files and indexed ranges.

    Use `read` for a single group or `for_each` for a sequence. Use
    `submit` and `finish` to overlap a read with work on `current()`.
    Any mutating call invalidates earlier borrows, including metadata.

    Preconditions:
        Keep the files and path identities stable for the reader's
        lifetime. Drive the reader from one thread.

    Safety:
        Truncating a file while a mapping is live can cause a process
        fault. Automatic selection can use mappings on Linux.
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
        depth: Int = 128,
    ) raises:
        """Takes ownership of the path list and opens files on demand.

        Args:
            paths: Regular files in sample index order. Pass `paths^` to
                transfer an existing list.
            method: Read policy. Defaults to `.auto`. An explicit method
                requires the corresponding platform and file support.
            max_bytes: Packed byte limit per slot, from 1 to 1 GiB.
                Defaults to 8 MiB. Overlap can use two slots.
            max_samples: Request limit per batch, from 1 to 1,048,576.
                Defaults to 4,096.
            max_open: Cached file limit, from 1 to 1,048,576. Defaults to
                64. Linux also caps it at half the soft descriptor limit.
            depth: Queue depth from 1 to 1,024. Defaults to 128.

        Raises:
            Error: If a limit is invalid, a path contains a null byte or
                a required queue cannot be opened.
        """
        self._io = _Engine(
            paths^, method, max_bytes, max_samples, max_open, depth
        )
        self._slots = []
        self._current = -1
        self._pending = False

    def method(self) -> ReadMethod:
        """Reports the current read method.

        Returns:
            The active method. Automatic selection can change it between
            batches.
        """
        return self._io.method

    def fallback_reason(self) -> Optional[String]:
        """Reports the most recent automatic fallback.

        Returns:
            A copy of the failure message, or `None` without a failure.
        """
        return self._io.fallback.copy()

    def stats(self) -> BatchStats:
        """Takes a snapshot without resetting the counters.

        Returns:
            The cumulative counts for this reader and its feeds.
        """
        return self._io.stats

    def max_bytes(self) -> Int:
        """Reports the payload budget.

        Returns:
            The maximum number of bytes in one packed batch.
        """
        return self._io.capacity

    def _idle(self) raises:
        if self._pending:
            raise Error(
                "Call finish() or cancel() before requesting another batch"
            )

    def _next_slot(self) -> Int:
        return 1 if self._current == 0 else 0

    def _start(
        mut self,
        requests: ImmSpan[Sample, _],
        *,
        keep: Bool = False,
        overlap: Bool = False,
        remaining: Int = Int.max,
        following: ImmSpan[Sample, _] = ImmSpan[Sample, ImmStaticOrigin](),
        hinted: Int = 0,
    ) raises -> Int:
        self._idle()
        if not keep:
            self._release()
        self._io.plan(requests, overlap=overlap)
        var advised = False
        var early = 0
        var ahead = 0
        if self._io.advise and (hinted or len(following)):
            advised, early, ahead = self._io.hint_prefix(
                requests, following, hinted
            )
        var index = self._next_slot()
        if index == len(self._slots):
            self._slots.append(_Slot(self._io.capacity, allow_view=True))
        self._io.start(
            self._slots[index], requests, remaining=remaining, hinted=advised
        )
        if early < ahead:
            # Only positioned reads have a lead. They finished in start.
            _ = self._io.hint_files(following[:ahead], skip=early)
        self._pending = True
        return ahead

    def submit(mut self, requests: ImmSpan[Sample, _]) raises:
        """Starts one batch while preserving the previous result.

        Borrow `current()` again after submitting. A synchronous method
        reads the bytes before returning. A queue can still require
        progress here when the group exceeds its depth or file budget.

        Args:
            requests: Ordered samples for the next batch. The reader
                does not retain the span.

        Raises:
            Error: If another group is pending, a request exceeds the
                limits or the read cannot start.
        """
        _ = self._start(requests, keep=True, overlap=True)

    def cancel(mut self) raises:
        """Drains and discards a pending batch, preserving `current()`.

        Does nothing when there is no pending batch.

        Raises:
            Error: If a read or a completion wait fails.
        """
        if self._pending:
            self._pending = False
            var index = self._next_slot()
            self._slots[index].source = None
            self._io.drain()

    def _release(mut self):
        if self._current >= 0:
            self._slots[self._current].source = None
            self._current = -1

    def current(self) raises -> Batch[_WindowOrigin[origin_of(self)]]:
        """Borrows the most recently published batch.

        Returns:
            The bytes and sample boundaries until the next mutation.

        Raises:
            Error: If the reader holds no completed batch.
        """
        if self._current < 0:
            raise Error("No completed batch")
        ref slot = self._slots[self._current]
        comptime origin = _WindowOrigin[origin_of(self)]
        # SAFETY: this slot holds the complete range and its metadata,
        # never the slot being filled. It keeps either region alive. Both
        # views borrow the reader interior, invalidated on mutation.
        var data: ImmSpan[Byte, origin]
        if case .some(ref source) = slot.source:
            var mapped = source[].bytes().as_imm()
            data = mapped.unsafe_origin_cast[origin]()
        else:
            var packed = slot.storage[].bytes().as_imm()
            data = packed.unsafe_origin_cast[origin]()
        return Batch[origin](
            data[slot.start : slot.start + slot.used],
            Span(slot.samples).unsafe_origin_cast[origin](),
        )

    def finish(
        mut self,
    ) raises -> Batch[_WindowOrigin[ImmOrigin(origin_of(self))]]:
        """Waits for the submitted batch and publishes it on success.

        Returns:
            The completed batch, borrowed until the next mutation.

        Raises:
            Error: If no batch is pending or the read fails. Reopen the
                reader after a terminal wait failure.
        """
        if not self._pending:
            raise Error("Call submit() first")
        self._pending = False
        var index = self._next_slot()
        self._io.finish(self._slots[index])
        self._release()
        self._current = index
        return self.current()

    def read(
        mut self, requests: ImmSpan[Sample, _]
    ) raises -> Batch[_WindowOrigin[ImmOrigin(origin_of(self))]]:
        """Replaces the current batch using one reusable slot.

        Args:
            requests: Ordered samples. Repeated and overlapping ranges
                each produce their own result.

        Returns:
            The packed batch, borrowed until the next mutation.

        Raises:
            Error: If a batch is pending, a request is invalid, the group
                exceeds a limit or a read fails. No partial result is
                published.
        """
        _ = self._start(requests)
        return self.finish()

    def for_each(
        mut self,
        requests: ImmSpan[Sample, _],
        batch_size: Int,
        body: Some[def[o: ImmOrigin](Batch[o]) raises -> None],
    ) raises:
        """Visits ordered groups, reading one ahead when a queue is active.

        For cold whole files, automatic positioned reads can also hint
        the next group before a callback. A final group may be short.
        Each batch is borrowed for one call.
        Earlier complete groups are delivered even if the next one fails.
        Raising in `body` discards any prefetched group and ends the loop.

        Args:
            requests: Samples in delivery order.
            batch_size: Positive number of samples per group, at most
                `max_samples`. Each group must also fit `max_bytes`.
            body: Callback that consumes one borrowed batch.

        Raises:
            Error: If a batch is pending, the group size is invalid, a
                read fails or the callback raises.
        """
        self._idle()
        if not 1 <= batch_size <= self._io.limit:
            raise Error("batch_size must be positive and within max_samples")
        var consumer_ns = 0
        var hinted = 0
        for i in range(0, len(requests), batch_size):
            var end = i + min(batch_size, len(requests) - i)
            var limit = end + min(batch_size, len(requests) - end)
            if not self._pending:
                # Extra opens would delay the first callback.
                hinted = self._start(
                    requests[i:end],
                    overlap=end < len(requests),
                    remaining=len(requests) - end,
                    following=requests[end:limit] if i else requests[:0],
                    hinted=hinted,
                )
            if self._io.cached.measuring:
                # The previous callback is on the path to this result. A
                # worker competing for the same cores can make the callback
                # slower even when little time remains in finish().
                self._io.cached.submit_ns += consumer_ns
            _ = self.finish()
            if self._io.queue and end < limit:
                try:
                    hinted = self._start(
                        requests[end:limit],
                        keep=True,
                        overlap=True,
                        remaining=len(requests) - limit,
                    )
                except e:
                    # Preserve the same completed prefix as synchronous I/O.
                    body(self.current())
                    raise e^
            var started = perf_counter_ns() if self._io.cached.measuring else 0
            try:
                body(self.current())
            except e:
                try:
                    self.cancel()
                except:
                    # A failed wait quarantines the queue. Preserve the
                    # earlier consumer error, even if cancellation failed.
                    pass
                raise e^
            consumer_ns = perf_counter_ns() - started if started else 0

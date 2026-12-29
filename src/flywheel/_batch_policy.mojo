"""Rules that choose a read method and spend read-ahead for one reader.

The policy sees requests, page residency and timings. It never opens a
file, submits a read or switches a method. The engine carries out each
choice and reports what happened.
"""

from std.ffi import external_call
from std.math import ceildiv
from std.memory import ArcPointer
from std.sys.info import CompilationTarget
from std.time import perf_counter_ns

from ._batch_history import _CachedReads, _DirectReuse, _Scatter
from ._posix import RESIDENCY_PAGES, Region, cache_visible, resident
from ._reads import direct_alignment
from .method import ReadMethod
from .sample import BatchStats, Sample, SampleInfo


struct _Shard(Movable):
    """An open file whose cached pages are probed only on request.

    The engine keeps the descriptor open for as long as a choice needs it.
    """

    var fd: Int32
    var size: Int
    # A mapping of the whole file saves creating another for each probe.
    var region: Optional[ArcPointer[Region]]

    def __init__(
        out self,
        fd: Int32,
        size: Int,
        var region: Optional[ArcPointer[Region]] = None,
    ):
        self.fd = fd
        self.size = size
        self.region = region^

    def cached(self, offset: Int, end: Int) -> Optional[Bool]:
        if case .some(ref region) = self.region:
            return resident(region[], offset, end)
        return resident(self.fd, offset, end)


struct _Choice(Movable):
    """The method for the next batches and any history it should start."""

    var method: ReadMethod
    var scatter: Optional[_Scatter]

    def __init__(
        out self,
        method: ReadMethod,
        var scatter: Optional[_Scatter] = None,
    ):
        self.method = method
        self.scatter = scatter^


@fieldwise_init
struct _Layout(TrivialRegisterPassable):
    """What the first requests suggest about the rest of a batch."""

    var bytes: Int
    # Byte ranges rather than whole files.
    var ranges: Bool
    # The batch probably needs several independent reads.
    var separate: Bool
    # One shard small enough to map while it is cached.
    var compact: Bool


struct _Policy(Movable):
    """Selection state carried between the batches of one reader."""

    var automatic: Bool
    var files: Int
    var capacity: Int
    var max_open: Int
    var depth: Int
    var map_limit: Int
    var probe_in: Int
    var next_file: Int
    var next_offset: Int
    var confirm_hot: Bool
    var advise: Bool
    var alignment: Int
    var fallback: Optional[String]
    var cached: _CachedReads
    var scatter: Optional[_Scatter]
    var reuse: Optional[_DirectReuse]

    def __init__(
        out self,
        method: ReadMethod,
        *,
        files: Int,
        capacity: Int,
        max_open: Int,
        depth: Int,
        map_limit: Int,
    ):
        self.automatic = method == .auto and CompilationTarget.is_linux()
        self.files = files
        self.capacity = capacity
        self.max_open = max_open
        self.depth = depth
        self.map_limit = map_limit
        self.probe_in = 0
        self.next_file = -1
        self.next_offset = 0
        self.confirm_hot = False
        self.advise = False
        self.alignment = 0
        self.fallback = None
        self.cached = _CachedReads()
        self.scatter = None
        self.reuse = _DirectReuse() if self.automatic else None

    def active(self) -> Bool:
        """Report whether batches need a choice, even after a fallback."""
        return self.automatic or Bool(self.fallback)

    def continues(mut self, requests: ImmSpan[Sample, _]) -> Bool:
        """Recognize a short read that starts where the last batch ended."""
        # A sampler may hand us a sequential scan one record at a time.
        # Let buffered readahead combine the short reads across calls.
        if (
            len(requests) != 1
            or self.next_file != requests[0].file
            or self.next_offset != requests[0].offset
            or not 0 < requests[0].count.or_else(0) < 256 << 10
        ):
            return False
        self.cached.measuring = False
        self.advise = False
        self.probe_in = 0
        return True

    def revisited(
        mut self, requests: ImmSpan[Sample, _], method: ReadMethod
    ) -> Optional[Sample]:
        """Return a page to probe when direct reads repeat earlier ones.

        Pass the result of that probe to `buffer`.
        """
        if method != .direct and not self.advise:
            return None
        guard case .some(ref history) = self.reuse else:
            return None
        if not history.repeated(requests):
            return None
        if method != .direct:
            # Check even a short cycle for cache hits or eviction.
            self.probe_in = 0
            return None
        # Check a page we actually read through the cache. Eviction or
        # pressure can make a whole buffered pass unprofitable.
        history.start_buffering()
        return history.first

    def buffer(mut self, kept: Bool) -> Bool:
        """Decide whether a repeated direct pass should use the cache."""
        if not kept:
            self.reuse = None
            return False
        self.cached.measuring = False
        self.advise = True
        self.probe_in = 31
        return True

    def due(mut self) -> Bool:
        """Count down to the next probe and end any trial when it arrives."""
        if self.probe_in:
            self.probe_in -= 1
            return False
        self.cached.measuring = False
        return True

    def choose(
        mut self,
        requests: ImmSpan[Sample, _],
        shard: _Shard,
        method: ReadMethod,
        path: StringSpan,
        mut stats: BatchStats,
        *,
        overlap: Bool,
    ) raises -> Optional[_Choice]:
        """Choose from the first file's cached pages and the request layout.

        `None` keeps the current method. Leave invalid requests to the
        ordinary read, which reports them with their sample index.
        """
        guard case .some(n) = self._first_bytes(requests[0], shard.size) else:
            return None
        self.probe_in = 31
        if len(requests) < 4 and n < (65536 if len(requests) == 1 else 32768):
            return None
        var layout = self._layout(requests, n, shard.size)
        # A previous buffered range may have pulled just this page in.
        # Check its neighbourhood before treating the shard as cached.
        var check_more = method != .pread or self.advise or layout.compact
        var end = shard.size if check_more and layout.ranges else 0
        guard case .some(hot) = shard.cached(requests[0].offset, end) else:
            return None
        var shuffle = (
            not hot
            and layout.compact
            and self._shuffle_hints(requests, n, shard.size)
        )
        var subset = (
            not hot
            and self.automatic
            and layout.compact
            and (layout.separate or shuffle)
            and self._hot_subset(shard, requests)
        )
        var cached = hot or subset
        if self.fallback:
            return _Choice(
                self._without_queue(
                    requests,
                    shard,
                    method,
                    layout,
                    cached=cached,
                    subset=subset,
                    mapped_bytes=stats.mapped_bytes,
                )
            )
        self.advise = False
        var scatter = not hot and self._may_scatter(
            layout, len(requests), shard.size
        )
        var choice: ReadMethod
        if cached:
            guard case .some(warm) = self._choose_cached(
                requests,
                shard,
                method,
                layout,
                overlap=overlap,
                subset=subset,
                mapped_bytes=stats.mapped_bytes,
            ) else:
                return None
            choice = warm
        else:
            choice = self._choose_cold(
                requests,
                shard,
                layout,
                path,
                stats,
                shuffle=shuffle,
                scatter=scatter,
            )
        if scatter and choice == .uring:
            return _Choice(
                choice, self._start_scatter(requests, shard.size, n, method)
            )
        return _Choice(choice)

    def _first_bytes(self, first: Sample, size: Int) -> Optional[Int]:
        """Measure the first request, unless it is empty or invalid."""
        var n = first.count.or_else(size)
        if (
            first.offset < 0
            or first.offset >= size
            or n <= 0
            or n > size - first.offset
            or n > self.capacity
        ):
            return None
        return n

    def _layout(
        self, requests: ImmSpan[Sample, _], n: Int, size: Int
    ) -> _Layout:
        var first = requests[0]
        var ranges = Bool(first.count)
        var separate = len(requests) >= 8
        if separate:
            if ranges:
                var second = requests[1]
                separate = second.file != first.file or (
                    second.offset != first.offset + n
                )
            else:
                separate = self.files > self.max_open
        var compact = (
            len(requests) >= 4
            and ranges
            and self.files == 1
            and n <= 131072
            and size <= self.map_limit
        )
        return _Layout(n, ranges, separate, compact)

    def _without_queue(
        mut self,
        requests: ImmSpan[Sample, _],
        shard: _Shard,
        method: ReadMethod,
        layout: _Layout,
        *,
        cached: Bool,
        subset: Bool,
        mapped_bytes: Int,
    ) -> ReadMethod:
        """Choose between mapping and positioned reads after a ring failure."""
        self.advise = not cached
        if cached and layout.compact and self.automatic:
            # Reuse the normal file and range checks without starting
            # another queue trial.
            var choice = self._hot_shard(
                requests,
                shard,
                method,
                layout.bytes,
                overlap=False,
                subset=subset,
                mapped_bytes=mapped_bytes,
            )
            if choice == .mmap:
                return .mmap
            # A warm header can hide scattered cold pages.
            self.advise = choice == .uring
        return .pread

    def _choose_cached(
        mut self,
        requests: ImmSpan[Sample, _],
        shard: _Shard,
        method: ReadMethod,
        layout: _Layout,
        *,
        overlap: Bool,
        subset: Bool,
        mapped_bytes: Int,
    ) -> Optional[ReadMethod]:
        """Choose for cached pages. `None` waits for another observation."""
        if layout.compact:
            return self._hot_shard(
                requests,
                shard,
                method,
                layout.bytes,
                overlap=overlap,
                subset=subset,
                mapped_bytes=mapped_bytes,
            )
        if self.confirm_hot and method == .uring:
            # One hot range near the end of a cold pass can otherwise
            # switch the next pass to synchronous reads. A buffered ring
            # benefits from the cache too. Wait for a second observation.
            self.confirm_hot = False
            return None
        if (
            layout.separate
            and self.depth >= 4
            and layout.bytes >= (1024 if layout.ranges else 16384)
        ):
            return self.cached.choose(.pread)
        return ReadMethod.pread

    def _choose_cold(
        mut self,
        requests: ImmSpan[Sample, _],
        shard: _Shard,
        layout: _Layout,
        path: StringSpan,
        mut stats: BatchStats,
        *,
        shuffle: Bool,
        scatter: Bool,
    ) raises -> ReadMethod:
        """Choose for pages that still need storage."""
        if shuffle:
            # Reuse the direct-read history to check even a short
            # loop for cached requests before the next periodic probe.
            if len(requests) >= 8:
                if case .some(ref history) = self.reuse:
                    var blocks = ceildiv(shard.size, _DirectReuse.BLOCK)
                    _ = history.track(requests[0], blocks)
            self.advise = True
            return .pread
        var choice = self._cold(
            requests, layout.bytes, path, stats, allow_scatter=scatter
        )
        if choice == .direct:
            choice = self._direct_method(
                requests,
                shard,
                layout.bytes,
                scattered_shard=layout.compact and layout.separate,
            )
        self.confirm_hot = choice == .uring and not layout.compact
        return choice

    def _may_scatter(self, layout: _Layout, count: Int, size: Int) -> Bool:
        """Check whether a shard is worth tracking for dense read-ahead."""
        return (
            layout.compact
            and layout.separate
            and self.depth >= 16
            and count >= 32
            and 256 <= layout.bytes <= 3 * _Scatter.PAGE
            and self.capacity >= _Scatter.BLOCK
            and 4 << 20 <= size <= 256 << 20
            and external_call["getpagesize", Int32]() == _Scatter.PAGE
        )

    def _start_scatter(
        mut self,
        requests: ImmSpan[Sample, _],
        size: Int,
        n: Int,
        method: ReadMethod,
    ) -> Optional[_Scatter]:
        """Create a history for a queued shuffle, unless one is active."""
        # A change of method discards any earlier history.
        if method == .uring and self.scatter:
            return None
        var subpage = 0 < self.alignment < _Scatter.PAGE
        if self.alignment != _Scatter.PAGE and not (
            subpage and n <= 1024 and _Scatter.dispersed(requests, size)
        ):
            return None
        self.advise = self.advise or n <= _Scatter.PAGE
        return _Scatter(size, subpage=subpage)

    def _cold(
        mut self,
        requests: ImmSpan[Sample, _],
        n: Int,
        path: StringSpan,
        mut stats: BatchStats,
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
            # Short sequential runs benefit from buffered readahead.
            if self._first_run(requests, n) < 512 << 10:
                return .pread
        # Sample the first cold shard once. The dependency still enforces
        # each file's actual constraints on every direct read.
        if not self.alignment:
            self.alignment = direct_alignment(path)
            stats.opens += 1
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
            if not self._aligned(requests):
                # Page-sized padding and bounce copies can cost more than
                # the page cache. Merged runs need only a single pread.
                return .pread if adjacent else .uring
            if adjacent:
                # Prefer buffered readahead to a single direct request
                # when the filesystem works in page-sized blocks.
                return .uring
        return .direct if adjacent or n > 4096 else .uring

    def _first_run(self, requests: ImmSpan[Sample, _], n: Int) -> Int:
        """Estimate the first merged read, up to one direct piece."""
        var first = requests[0]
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
        return merged

    def _aligned(self, requests: ImmSpan[Sample, _]) -> Bool:
        """Check whether the first requests suit direct reads in place."""
        # Short metadata ranges can misalign every following output
        # even when the first two files contain aligned frames.
        var combined = 0
        for r in requests[: min(8, len(requests))]:
            combined |= r.offset | r.count.or_else(0)
        return combined % self.alignment == 0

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

    def _hot_subset(self, shard: _Shard, requests: ImmSpan[Sample, _]) -> Bool:
        # A sampler can repeatedly visit the same subset without ever
        # reading the pages between records. Probe up to eight intervals.
        var count = min(64, len(requests))
        if count < 8:
            return False
        for i in range(8):
            var r = requests[i * (count - 1) // 7]
            var n = r.count.or_else(0)
            if (
                r.file != 0
                or r.offset < 0
                or not 0 < n <= shard.size - r.offset
            ):
                return False
            var pages = shard.cached(r.offset, r.offset + n)
            if not pages.or_else(False):
                return False
        return True

    def _hot_shard(
        mut self,
        requests: ImmSpan[Sample, _],
        shard: _Shard,
        method: ReadMethod,
        n: Int,
        *,
        overlap: Bool,
        subset: Bool,
        mapped_bytes: Int,
    ) -> ReadMethod:
        var size = shard.size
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
                and not self._hot_subset(shard, requests)
            ):
                until = high
                last = max(low, high - RESIDENCY_PAGES * page)
        if (
            (method != .mmap and not cache_visible(shard.fd, size, page))
            or (low < start and not shard.cached(low, until).or_else(False))
            or (high > end and not shard.cached(last, until).or_else(False))
            or (
                not start <= middle < end
                and not shard.cached(middle, until).or_else(False)
            )
        ):
            return .uring if runs > 1 else .pread
        if compare and runs >= 8 and mapped_bytes >= size:
            # For small groups and large records, initial faults
            # can dominate a short synchronous trial.
            return self.cached.choose(.mmap)
        if method != .mmap:
            # Recheck the next group. A short header often precedes a
            # change in locality.
            self.probe_in = 0
        elif not compare:
            self.probe_in = 127
        return .mmap

    def _direct_method(
        mut self,
        requests: ImmSpan[Sample, _],
        shard: _Shard,
        n: Int,
        *,
        scattered_shard: Bool,
    ) -> ReadMethod:
        """Decide whether a cold direct candidate should use the cache."""
        guard case .some(ref history) = self.reuse else:
            return .direct
        var first = requests[0]
        if history.buffered:
            if Bool(history.first.count) == Bool(first.count):
                if not history.seen(first):
                    self.advise = True
                    return .pread
                # The neighbourhood can be cold between sparse ranges.
                if first.count and resident(shard.fd, first.offset).or_else(
                    False
                ):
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
            var count = self.files
            if first.count:
                count = ceildiv(shard.size, _DirectReuse.BLOCK)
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

    def fall_back(mut self, reason: Error, *, mapped: Bool):
        """Rule out queued methods for this reader after a failure."""
        # Keep mapping eligible until a mapping itself fails.
        self.automatic = self.automatic and not mapped
        self.probe_in = 0
        self.reuse = None
        self.advise = not self.cached.measuring
        self.cached.measuring = False
        self.fallback = String(reason)

    def needs_hints(self, requests: ImmSpan[Sample, _]) -> Bool:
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

    def may_hint_next(self) -> Bool:
        # A repeat in the group in progress can itself trigger a cache
        # probe. Leave that observation unbiased too.
        if case .some(ref history) = self.reuse:
            if len(history.bits):
                return False
        return self.probe_in > 0

    def issued(mut self, samples: ImmSpan[SampleInfo, _], method: ReadMethod):
        """Remember which blocks a direct or hinted batch has read."""
        if method == .direct or self.advise:
            if case .some(ref history) = self.reuse:
                history.mark(samples)

    def finished(
        mut self, samples: ImmSpan[SampleInfo, _], used: Int, since: Int
    ):
        """Record a completed batch and the wait that began at `since`."""
        self.next_file = -1
        if self.automatic and len(samples) == 1 and used:
            self.next_file = samples[0].file
            self.next_offset = samples[0].offset + samples[0].count
        if self.cached.measuring:
            # Exclude arbitrary delays between manual submit and finish.
            var ns = self.cached.submit_ns + perf_counter_ns() - since
            if self.cached.observe(used, ns):
                self.probe_in = 0

    def warm(
        mut self,
        fd: Int32,
        size: Int,
        samples: ImmSpan[SampleInfo, _],
        mut stats: BatchStats,
        remaining: Int,
    ):
        """Check for a dense shuffle while the queue reads this group."""
        guard case .some(ref history) = self.scatter else:
            return
        var groups = history.groups
        if history.hint(fd, size, samples, self.capacity, stats, remaining):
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

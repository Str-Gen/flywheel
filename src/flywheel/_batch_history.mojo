"""Bounded histories for choosing a read method and warming a shard."""

from max.algorithm import parallelize
from std.bit import pop_count
from std.collections import BitSet
from std.math import ceildiv
from std.runtime import parallelism_level
from std.sys.info import num_physical_cores

from ._posix import hint_pages
from .method import ReadMethod
from .sample import BatchStats, Sample, SampleInfo


struct _CachedReads(Movable):
    """Compare two methods once, on actual batches of cached data."""

    comptime _SETTLE = 2
    comptime _BASELINE = 6
    comptime _RING_SETTLE = 20
    comptime _SAMPLES = 20
    comptime _CHECKS = 8

    var queued: Bool
    var sample: Int
    var costs: Array[Float64, Self._SAMPLES]
    var baseline: Float64
    var checks: Int
    var slow: Int
    var measuring: Bool
    var submit_ns: Int
    var workers: Int

    def __init__(out self):
        self.queued = False
        self.sample = -Self._SETTLE
        self.costs = Array[Float64, Self._SAMPLES](fill=0)
        self.baseline = 0
        self.checks = 0
        self.slow = 0
        self.measuring = False
        self.submit_ns = 0
        self.workers = -1

    def samples(self) -> Int:
        # A synchronous baseline needs no worker startup. Leave more of
        # the first pass for the queue, including its confirmation checks.
        return len(self.costs) if self.queued else Self._BASELINE

    def budget(mut self) -> Int:
        if self.workers < 0:
            # Use the runtime's existing worker budget. Enumerating
            # performance cores can migrate the reader during the trial.
            var cores = num_physical_cores()
            var available = min(cores, parallelism_level())
            self.workers = available if 2 * available >= cores else 0
        return self.workers

    def choose(mut self, synchronous: ReadMethod) -> ReadMethod:
        if self.queued and self.budget() < (3 if synchronous == .mmap else 2):
            self.measuring = False
            return synchronous
        self.measuring = self.sample < self.samples()
        return .uring if self.queued else synchronous

    def observe(mut self, count: Int, ns: Int) -> Bool:
        """Return whether to reconsider the method before the next batch."""
        if not count:
            return False
        if self.sample >= 0:
            self.costs[self.sample] = Float64(ns) / Float64(count)
        self.sample += 1
        var samples = self.samples()
        if self.sample < samples:
            return False
        sort(Span(self.costs)[:samples])
        var mid = samples // 2
        var median = (self.costs[mid - 1] + self.costs[mid]) / 2
        if not self.queued:
            self.baseline = median
            # The first queued batches include worker startup even when
            # the input is cached. Measure after they have settled.
            self.sample = -Self._RING_SETTLE
            self.queued = True
        elif not self.checks and median * 1.05 >= self.baseline:
            # Startup can spill into several timed groups. Confirm a
            # clear loss twice and allow up to four groups for close calls.
            if not self.slow or (
                self.slow < 3 and median < self.baseline * 1.25
            ):
                self.slow += 1
                self.sample = 0
                return False
            self.queued = False
        else:
            # A fast median can hide frequent long waits for a worker.
            # Check sustained cost, ignoring a single outlier per group.
            # Start a new streak on the first winning median. Earlier
            # startup comparisons did not measure this average.
            if not self.checks:
                self.slow = 0
            var cost: Float64 = 0
            for i in range(len(self.costs) - 1):
                cost += self.costs[i]
            if cost > self.baseline * Float64(len(self.costs) - 1) * 1.15:
                self.slow += 1
            else:
                self.slow = 0
            self.checks += 1
            if self.slow >= 2:
                self.queued = False
            elif self.checks < Self._CHECKS:
                self.sample = 0
                return False
        self.measuring = False
        return True


@fieldwise_init
struct _Area(Copyable):
    var starts: Array[UInt64, 2]
    var hinted: Bool


struct _Scatter(Movable):
    """Track distinct requests in one cold shard, one bit per start page."""

    comptime PAGE = 4096
    comptime BLOCK = 128 * Self.PAGE
    comptime PER_GROUP = 8
    comptime EARLY_GROUPS = 8
    comptime _LOCAL_PAGES = 48
    var size: Int
    var subpage: Bool
    var areas: List[_Area]
    var groups: Int
    var seen: Int
    var near: Int
    var demand: Int
    var hinted: Int

    def __init__(out self, size: Int, *, subpage: Bool = False):
        self.size = size
        self.subpage = subpage
        self.areas = List[_Area](
            length=ceildiv(size, Self.BLOCK),
            fill=_Area(Array[UInt64, 2](fill=0), False),
        )
        self.groups = 0
        self.seen = 0
        self.near = 0
        self.demand = 0
        self.hinted = 0

    @staticmethod
    def dispersed(requests: ImmSpan[Sample, _], size: Int) -> Bool:
        """Check for wide jumps among the first requested ranges."""
        # A regular stride or a small working set often benefits more
        # from kernel readahead. Check only the first sixteen gaps.
        var jumps = 0
        var previous = 0
        for i in range(min(17, len(requests))):
            var start = requests[i].offset
            if not 0 <= start < size:
                return False
            if i and abs(start - previous) >= size // 4:
                jumps += 1
            previous = start
        return jumps >= 4

    @staticmethod
    def hint_ranges(
        fd: Int32,
        size: Int,
        requests: ImmSpan[Sample, _],
        order: ImmSpan[Int, _],
        mut stats: BatchStats,
    ):
        """Warm exact ranges of an open shard before queue submission."""
        for i in order:
            var r = requests[i]
            var n = r.count.or_else(0)
            if r.file != 0 or r.offset < 0 or not 0 <= n <= size - r.offset:
                # Leave the error and its sample index to the ordinary read.
                return
        var accepted = Array[Tuple[Int, Int], 2](fill=(0, 0))
        var results = Span(accepted)
        var length = len(order)

        def warm(part: Int) {imm}:
            var calls = 0
            var total = 0
            for i in order[part * length // 2 : (part + 1) * length // 2]:
                var r = requests[i]
                var n = r.count.or_else(0)
                if hint_pages(fd, r.offset, n):
                    total += n
                    calls += 1
            results[part] = (total, calls)

        # Both halves borrow the same descriptor until the join. The
        # reader alone owns the queue, file cache and cumulative counters.
        parallelize(warm, 2, 2)
        for count, calls in accepted:
            stats._record_hint(count, calls=calls)

    def _budget(mut self, samples: ImmSpan[SampleInfo, _]) -> Tuple[Int, Int]:
        """Return the byte allowance and required start pages per area."""
        var spread: UInt64 = 0
        var fresh = 0
        for sample in samples:
            if not 256 <= sample.count <= 3 * Self.PAGE:
                continue
            var page = sample.offset // Self.PAGE
            var bit = UInt64(1) << UInt64(page % 64)
            ref mask = self.areas[page // 128].starts[(page // 64) % 2]
            spread |= bit
            # Aligned two-page records can cover a shard without a
            # single pair of consecutive start pages. Count their full
            # width in this group's spread, but only mark the start.
            var step: UInt64 = 1
            if sample.count == 2 * Self.PAGE and not sample.offset % Self.PAGE:
                step = 2
                spread |= bit << 1
            if mask & bit:
                continue
            if mask & ((bit << step) | (bit >> step)):
                self.near += 1
            mask |= bit
            fresh += 1
            self.demand += sample.count
        self.seen += fresh
        if fresh * 8 < len(samples):
            return 0, 0
        self.groups += 1
        var pages = ceildiv(self.size, Self.PAGE)
        # A dense shuffle has roughly seen**2 / pages neighbouring
        # starts early in a pass. Also check the current group. A shuffle
        # can turn into a sparse stride or a loop over a small subset.
        if (
            self.groups <= Self.EARLY_GROUPS
            or Int(pop_count(spread)) <= min(32, len(samples) // 2)
            or self.near * 2 * pages < self.seen * self.seen
            or (
                self.demand >= self.seen * Self.PAGE
                and fresh * 8 < len(samples) * 7
            )
        ):
            return 0, 0
        # Wait for substantial coverage by bytes or by distinct pages.
        # Several short records can share each page.
        var limit = Self.PER_GROUP * Self.BLOCK
        var short = self.demand <= self.seen * (Self.PAGE // 4)
        if self.subpage:
            # With finer direct alignment, exact requests alone often
            # bring in most pages. Avoid amplifying a partial shuffle.
            if short and self.seen * 4 >= pages * 3:
                return limit, 2
            return 0, 0
        # Exact hints can cover a short shuffle cheaply. With two-page
        # records they remain competitive well into the pass. Require
        # local density until starts cover a quarter of the pages.
        if self.seen * 4 <= pages and (
            (self.groups <= 16 and self.demand <= self.seen * Self.PAGE)
            or self.demand == self.seen * 2 * Self.PAGE
        ):
            return limit, Self._LOCAL_PAGES
        if self.seen * 3 >= pages or (short and self.seen * 4 >= pages):
            return limit, 2
        if self.demand * 8 <= self.size:
            # A shuffle confined to a narrow part of the shard can be
            # dense locally. Require 48 of this area's 128 start pages.
            return limit, Self._LOCAL_PAGES
        if self.groups <= 16:
            limit = Self.BLOCK
        return min(limit, 4 * self.demand - self.hinted), 2

    def _broad_budget(self, remaining: Int) -> Int:
        # In for_each each remaining request can add at most one observed
        # start page. Individual calls have no known end (Int.max).
        var pages = ceildiv(self.size, Self.PAGE)
        var limit = Self.PER_GROUP * Self.BLOCK
        if remaining >= ceildiv(3 * pages, 8) - self.seen:
            return limit
        # Scale the total allowance from zero at a quarter of the pages
        # to the file size at three eighths. Crossing the lower threshold
        # by one request must not suddenly warm the whole shard.
        var starts = self.seen + remaining
        var allowed = 2 * (4 * starts - pages) * Self.PAGE
        return min(limit, max(0, allowed - self.hinted))

    def hint(
        mut self,
        fd: Int32,
        size: Int,
        samples: ImmSpan[SampleInfo, _],
        capacity: Int,
        mut stats: BatchStats,
        remaining: Int,
    ) -> Bool:
        # All nonempty ranges have been validated against this file.
        if len(samples) < 32 or self.size != size or self.hinted == self.size:
            return False
        var group = samples[: min(256, len(samples))]
        var allowance, required = self._budget(group)
        var budget = min(capacity, allowance)
        if budget < Self.BLOCK:
            return False
        if required < Self._LOCAL_PAGES:
            var broad = self._broad_budget(remaining)
            if broad < Self.BLOCK:
                required = Self._LOCAL_PAGES
            else:
                budget = min(budget, broad)
        var selected = Array[Int, Self.PER_GROUP](fill=0)
        var jobs = 0
        for sample in group:
            if budget < Self.BLOCK:
                break
            if not sample.count:
                continue
            var i = sample.offset // Self.BLOCK
            ref area = self.areas[i]
            if area.hinted:
                continue
            var pages = pop_count(area.starts[0]) + pop_count(area.starts[1])
            if Int(pages) < required:
                continue
            selected[jobs] = i
            jobs += 1
            area.hinted = True
            budget -= Self.BLOCK
        return self._warm(fd, Span(selected)[:jobs], stats)

    def _warm(
        mut self, fd: Int32, selected: ImmSpan[Int, _], mut stats: BatchStats
    ) -> Bool:
        # A large WILLNEED can block on storage. Let a few independent
        # ranges make progress together while the ring reads this group.
        var jobs = len(selected)
        if not jobs:
            return False
        var size = self.size
        # A successful WILLNEED can cover only the first 128 KiB.
        # Split the late hints for short records on these filesystems.
        var step = 128 << 10 if self.subpage else Self.BLOCK
        var accepted = Array[Tuple[Int, Int], Self.PER_GROUP](fill=(0, 0))
        var results = Span(accepted)

        def warm(i: Int) {imm}:
            var start = selected[i] * Self.BLOCK
            var end = min(start + Self.BLOCK, size)
            var calls = 0
            var total = 0
            for pos in range(start, end, step):
                var count = min(step, end - pos)
                if hint_pages(fd, pos, count):
                    total += count
                    calls += 1
            # Each worker writes a distinct result. Only the caller uses
            # the queue and updates the history and counters after the join.
            results[i] = (total, calls)

        if jobs >= 2 and parallelism_level() >= 2:
            parallelize(warm, jobs, 2)
        else:
            for i in range(jobs):
                warm(i)
        var before = self.hinted
        for i in range(jobs):
            var count, calls = accepted[i]
            if not calls:
                self.areas[selected[i]].hinted = False
                continue
            self.hinted += count
            stats._record_hint(count, calls=calls)
        return self.hinted > before


struct _DirectReuse(Movable):
    """Detect revisits that direct reads cannot reveal in the page cache."""

    comptime BLOCK = 4096
    var first: Sample
    var buffered: Bool
    var bits: List[BitSet[64]]

    def __init__(out self):
        self.first = Sample(-1)
        self.buffered = False
        self.bits = []

    def track(mut self, first: Sample, count: Int) -> Bool:
        if len(self.bits) or not 1 <= count <= 65536:
            return False
        self.first = first
        self.bits = List[BitSet[64]](
            length=ceildiv(count, 64), fill=BitSet[64]()
        )
        return True

    def seen(self, request: Sample) -> Bool:
        # Planning can precede validation. A miss or an unrelated layout
        # leaves validation and diagnostics to the normal issue path.
        if Bool(self.first.count) != Bool(request.count):
            return False
        if request.count and request.file != self.first.file:
            return False
        var key = (
            request.offset // Self.BLOCK if request.count else request.file
        )
        if key < 0 or key // 64 >= len(self.bits):
            return False
        return self.bits[key // 64].test(key % 64)

    def repeated(self, requests: ImmSpan[Sample, _]) -> Bool:
        var count = min(len(requests), 32)
        if count < 4 or not len(self.bits):
            return False
        var hits = 0
        for r in requests[:count]:
            hits += Int(self.seen(r))
        return 4 * hits >= 3 * count

    def mark(mut self, samples: ImmSpan[SampleInfo, _]):
        if not len(self.bits):
            return
        for s in samples[: min(len(samples), 256)]:
            if not s.count or (not self.first.count and s.offset):
                continue
            var key = s.offset // Self.BLOCK if self.first.count else s.file
            if key // 64 < len(self.bits):
                self.bits[key // 64].set(key % 64)

    def start_buffering(mut self):
        # From now on a bit means we have issued a buffered read here.
        self.buffered = True
        for ref word in self.bits:
            word.clear_all()

"""Exact ordered batches over a stable catalogue of regular files."""

from max.algorithm import parallelize
from std.bit import pop_count
from std.collections import BitSet
from std.ffi import external_call
from std.math import ceildiv
from std.memory import ArcPointer
from std.runtime import parallelism_level
from std.sys.info import CompilationTarget, num_physical_cores
from std.time import perf_counter_ns

from ._posix import (
    MAX_READ_BYTES,
    RESIDENCY_PAGES,
    CachedFile,
    Region,
    cache_visible,
    file_size,
    pread_all,
    resident,
)
from ._reads import OpenFile, Reads, direct_alignment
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


def _hint(fd: Int32, offset: Int, count: Int) -> Bool:
    """Request page-cache read-ahead for a nonempty interval in this file."""
    comptime if CompilationTarget.is_linux():
        comptime POSIX_FADV_WILLNEED = Int32(3)
        return not external_call["posix_fadvise", Int32](
            fd, offset, count, POSIX_FADV_WILLNEED
        )
    else:
        return False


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
            # Only a repeated slowdown overturns an initial win.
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
        """Check that the short records are widely scattered."""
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
                # A zero length would ask Linux to read through EOF.
                if n and _hint(fd, r.offset, n):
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
            return limit, 48
        if self.seen * 3 >= pages or (short and self.seen * 4 >= pages):
            return limit, 2
        if self.demand * 8 <= self.size:
            # A shuffle confined to a narrow part of the shard can be
            # dense locally. Require 48 of this area's 128 start pages.
            return limit, 48
        if self.groups <= 16:
            limit = Self.BLOCK
        return min(limit, 4 * self.demand - self.hinted), 2

    def hint(
        mut self,
        entry: _Entry,
        samples: ImmSpan[SampleInfo, _],
        capacity: Int,
        mut stats: BatchStats,
    ) -> Bool:
        # All nonempty ranges have been validated against this file.
        if (
            len(samples) < 32
            or self.size != entry.size
            or self.hinted == self.size
        ):
            return False
        var group = samples[: min(256, len(samples))]
        var allowance, required = self._budget(group)
        var budget = min(capacity, allowance)
        if budget < Self.BLOCK:
            return False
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
        return self._warm(entry.handle.fd(), Span(selected)[:jobs], stats)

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
                if _hint(fd, pos, count):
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
            if _hint(f.handle.fd(), r.offset, n):
                self.stats._record_hint(n)
        return limit

    def _hint_whole(mut self, requests: ImmSpan[Sample, _], after: Int) -> Bool:
        if (
            len(requests) > self.limit
            or not 2 <= len(requests) <= min(self.depth, self.max_open) - after
        ):
            return False
        for r in requests:
            if r.count:
                return False
        _ = self._advise(requests, 0, 0, False)
        return True

    def hint_files(
        mut self, requests: ImmSpan[Sample, _], *, after: Int = 0
    ) -> Bool:
        """Start a whole group in the page cache without borrowing a slot.

        Include the preceding group in both budgets. Never warm a file
        that the next decision will probe for page residency.
        """
        comptime if CompilationTarget.is_linux():
            if (
                self.method == .pread
                and (not after or self.probe_in > 0)
                and self._needs_hints(requests)
            ):
                if after:
                    # The group in progress can itself complete a
                    # repeat. Leave the next cache observation unbiased.
                    if case .some(ref history) = self.reuse:
                        if len(history.bits):
                            return False
                return self._hint_whole(requests, after)
        return False

    def hint_following(mut self, requests: ImmSpan[Sample, _]):
        """Hint one caller-supplied group after completing the current one."""
        comptime if CompilationTarget.is_linux():
            # Only on permanent fallback. An interleaved feed can observe
            # a hit from its own earlier hints while the other feed is
            # still cold. The caller knows which group it will need next.
            if self.fallback and self.method == .pread:
                _ = self._hint_whole(requests, 0)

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
        var checked = -1
        var advised = 0 if hints else len(requests)
        while at < len(requests):
            comptime if CompilationTarget.is_linux():
                if at >= advised:
                    advised = self._advise(requests, at, slot.used, grouped)
            var i = self.order[at] if grouped else at
            var request = requests[i]
            var file = request.file
            if file < 0 or file >= len(self.paths):
                raise Error(t"sample {i}: invalid file index {file}")
            var index: Int
            try:
                index = self._open(file)
            except e:
                self.retry = self.method == .direct
                raise Error(
                    t"sample {i}, file {file} ({self.paths[file]}): {e}"
                )
            guard case .some(ref entry) = self.files[index] else:
                raise Error("Missing file cache entry")
            var start = slot.samples[i].start if grouped else slot.used
            var n = 0
            var offset = request.offset
            # Merge only exact neighbours in both source and output.
            while at < len(requests):
                i = self.order[at] if grouped else at
                var part = requests[i]
                if part.file != file or part.offset != offset + n:
                    break
                if grouped and slot.samples[i].start != start + n:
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
                    start,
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
                        offset, slot.storage[].bytes()[start : start + n]
                    )
                    self.stats.mapped_bytes += n
            else:
                var dst = slot.storage[].bytes()[start : start + n]
                var rc = pread_all(entry.handle.fd(), dst, offset, n)
                if rc:
                    raise Error(
                        t"file {file}: pread at offset {offset}, count {n},"
                        t" errno {rc}"
                    )
        if case .some(ref queue) = self.queue:
            queue.submit()
            if case .some(ref history) = self.scatter:
                if case .some(ref f) = self.files[0]:
                    var groups = history.groups
                    if history.hint(f, slot.samples, self.capacity, self.stats):
                        # Even one unhinted full area can leave many
                        # random faults after a switch to mapping. A
                        # short tail may never receive enough requests.
                        var left = history.size - history.hinted
                        self.probe_in = 2 if left < _Scatter.BLOCK else 31
                    if history.groups == groups:
                        # The first repeat can mean a small working set.
                        # Check for cached ranges once when we stop
                        # issuing exact hints, before widening any.
                        if self.advise and 0 < groups <= _Scatter.EARLY_GROUPS:
                            self.probe_in = 0
                        self.advise = False
                    elif history.subpage and history.hinted:
                        self.advise = False
        if self.method == .direct or self.advise:
            if case .some(ref history) = self.reuse:
                history.mark(slot.samples)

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
        if self.cached.measuring:
            self.cached.submit_ns = perf_counter_ns() - t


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
        depth: Int = 128,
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

    def fallback_reason(self) -> Optional[String]:
        """Report a failed automatic selection, if any."""
        return self._io.fallback.copy()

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

    def _next_slot(self) -> Int:
        return 1 if self._current == 0 else 0

    def _start(
        mut self,
        requests: ImmSpan[Sample, _],
        *,
        keep: Bool = False,
        overlap: Bool = False,
    ) raises:
        self._idle()
        if not keep:
            self._release()
        self._io.plan(requests, overlap=overlap)
        var index = self._next_slot()
        if index == len(self._slots):
            self._slots.append(_Slot(self._io.capacity, allow_view=True))
        self._io.start(self._slots[index], requests)
        self._pending = True

    def submit(mut self, requests: ImmSpan[Sample, _]) raises:
        """Start the next batch. Borrow current() again to work during I/O."""
        self._start(requests, keep=True, overlap=True)

    def cancel(mut self) raises:
        """Drain and discard the submitted batch. A read error still raises."""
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
        """Borrow the most recently completed batch."""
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
        """Wait for the submitted batch. Never publish an incomplete result."""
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
        """Read one bounded batch, reusing a single slot."""
        self._start(requests)
        return self.finish()

    def for_each(
        mut self,
        requests: ImmSpan[Sample, _],
        batch_size: Int,
        body: Some[def[o: ImmOrigin](Batch[o]) raises -> None],
    ) raises:
        """Visit ordered groups, reading one ahead when a queue is active.

        A final group may be short. Each batch is borrowed for one call.
        Earlier complete groups are delivered even if the next one fails.
        Raising in body discards any prefetched group and ends the loop.
        """
        self._idle()
        if not 1 <= batch_size <= self._io.limit:
            raise Error("batch_size must be positive and within max_samples")
        var consumer_ns = 0
        for i in range(0, len(requests), batch_size):
            var end = i + min(batch_size, len(requests) - i)
            if not self._pending:
                self._start(requests[i:end], overlap=end < len(requests))
            if self._io.cached.measuring:
                # The previous callback is on the path to this result. A
                # worker competing for the same cores can make the callback
                # slower even when little time remains in finish().
                self._io.cached.submit_ns += consumer_ns
            _ = self.finish()
            if self._io.queue and end < len(requests):
                var limit = end + min(batch_size, len(requests) - end)
                try:
                    self.submit(requests[end:limit])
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

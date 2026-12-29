"""Exact ordered batches over a stable catalogue of regular files."""

from max.gpu.host import DeviceContext
from std.ffi import external_call
from std.memory import ArcPointer
from std.runtime import parallelism_level
from std.sys.info import CompilationTarget
from std.time import perf_counter_ns

from ._batch_history import _Scatter
from ._batch_policy import _Policy, _Shard
from ._binding import CAN_BIND
from ._posix import (
    MAX_READ_BYTES,
    CachedFile,
    Region,
    file_size,
    hint_pages,
    pread_all,
    resident,
)
from ._reads import OpenFile, Reads
from .feed import BatchFeed, _Body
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
    var retry: Bool
    var order: List[Int]
    var policy: _Policy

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
            raise Error(t"batch_bytes must be 1..{MAX_READ_BYTES}")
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
        self.stats = BatchStats()
        self.poisoned = False
        self.retry = False
        self.order = []
        self.policy = _Policy(
            method,
            files=len(self.paths),
            capacity=capacity,
            max_open=self.max_open,
            depth=depth,
            map_limit=self.map_limit,
        )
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
        self.policy.scatter = None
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

    def _shard(self, entry: _Entry) -> _Shard:
        """Describe an open file to the policy."""
        # Auto maps only a single shard that fits in one window.
        if case .some(ref mapped) = self.mapping:
            if len(self.paths) == 1 and mapped.start == 0:
                return _Shard(
                    entry.handle.fd(), entry.size, mapped.region.copy()
                )
        return _Shard(entry.handle.fd(), entry.size)

    def _kept(mut self, sample: Sample) -> Bool:
        """Check whether a page we once read is still in the cache."""
        try:
            var index = self._open(sample.file)
            if case .some(ref entry) = self.files[index]:
                return resident(entry.handle.fd(), sample.offset).or_else(False)
        except:
            pass
        return False

    def _choose(mut self, requests: ImmSpan[Sample, _], overlap: Bool) raises:
        """Show the policy the first file and carry out its choice."""
        if not len(requests):
            return
        if self.policy.continues(requests):
            self._switch(.pread)
            return
        if case .some(page) = self.policy.revisited(requests, self.method):
            var kept = self._kept(page)
            if self.policy.buffer(kept):
                self._switch(.pread)
                return
        if not self.policy.due():
            return
        var file = requests[0].file
        if file < 0 or file >= len(self.paths):
            return
        var index: Int
        try:
            index = self._open(file)
        except:
            # Report input errors with sample identity in _issue.
            return
        guard case .some(ref entry) = self.files[index] else:
            return
        var decision = self.policy.choose(
            requests,
            self._shard(entry),
            self.method,
            self.paths[file],
            self.stats,
            overlap=overlap,
        )
        if case .some(var choice) = decision^:
            self._switch(choice.method)
            if choice.scatter:
                self.policy.scatter = choice.scatter.take()

    def _fallback(mut self, reason: Error) raises:
        self.policy.fall_back(reason, mapped=self.method == .mmap)
        self._switch(.pread)
        self.retry = False

    def finish(mut self, mut slot: _Slot) raises:
        var t = perf_counter_ns() if self.policy.cached.measuring else 0
        try:
            self.drain()
        except e:
            if not self.policy.automatic or self.poisoned or not self.retry:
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
        self.policy.finished(slot.samples, slot.used, t)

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
            and self.policy.scatter
            and self.policy.alignment == _Scatter.PAGE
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
            # A previously hinted prefix still counts against batch_bytes.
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
                and (not after or self.policy.may_hint_next())
                and self.policy.needs_hints(requests)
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
        if not 2 <= len(following) <= n or not self.policy.may_hint_next():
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
            if self.policy.fallback and self.method == .pread:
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
                        t" {slot.used}, batch_bytes={self.capacity}"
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
        var hints = not hinted and self.policy.needs_hints(requests)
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
                            sparse=self.policy.automatic and at < len(requests),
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
        if not self.policy.scatter:
            return
        # A scatter history exists only for a reader of a single shard.
        if case .some(ref f) = self.files[0]:
            self.policy.warm(
                f.handle.fd(), f.size, samples, self.stats, remaining
            )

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
        if self.policy.active():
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
        var t = perf_counter_ns() if self.policy.cached.measuring else 0
        try:
            self._issue(slot, requests, hinted=hinted)
        except e:
            if self.poisoned:
                raise e^
            self.drain()
            if not self.policy.automatic or not self.retry:
                raise e^
            self._fallback(e)
            slot.samples.clear()
            slot.used = 0
            self._issue(slot, requests)
        self._warm_shard(slot.samples, remaining)
        self.policy.issued(slot.samples, self.method)
        if self.policy.cached.measuring:
            self.policy.cached.submit_ns = perf_counter_ns() - t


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
    # Idle between calls. Each device for_each drains it before returning.
    # Even an empty Optional instantiates the feed's destructor, which
    # needs an accelerator target.
    var _feed: Optional[BatchFeed] if CAN_BIND else NoneType

    def __init__(
        out self,
        var paths: List[String],
        *,
        method: ReadMethod = .auto,
        batch_bytes: Int = 8 << 20,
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
            batch_bytes: Packed byte limit per slot, from 1 to 1 GiB.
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
            paths^, method, batch_bytes, max_samples, max_open, depth
        )
        self._slots = []
        self._current = -1
        self._pending = False
        comptime if CAN_BIND:
            self._feed = Optional[BatchFeed]()
        else:
            self._feed = None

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
        return self._io.policy.fallback.copy()

    def stats(self) -> BatchStats:
        """Takes a snapshot without resetting the counters.

        Returns:
            The cumulative counts for this reader and its feeds.
        """
        return self._io.stats

    def batch_bytes(self) -> Int:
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
        if self._io.policy.advise and (hinted or len(following)):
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
                `max_samples`. Each group must also fit `batch_bytes`.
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
            if self._io.policy.cached.measuring:
                # The previous callback is on the path to this result. A
                # worker competing for the same cores can make the callback
                # slower even when little time remains in finish().
                self._io.policy.cached.submit_ns += consumer_ns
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
            var started = (
                perf_counter_ns() if self._io.policy.cached.measuring else 0
            )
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

    def for_each(
        mut self,
        ctx: DeviceContext[],
        requests: ImmSpan[Sample, _],
        batch_size: Int,
        body: Some[_Body],
    ) raises:
        """Delivers ordered groups to a device and waits for its work.

        The first call reserves and registers two upload slots of
        `batch_bytes()`. The reader keeps them for later calls on the
        same context. Another context replaces them and an error releases
        them. Use a `BatchFeed` per device to serve several devices or to
        choose the transfer policy. `current()` stays unchanged.

        Args:
            ctx: The context for uploads and consumer work.
            requests: Samples in delivery order.
            batch_size: Positive number of samples per group, at most
                `max_samples`. Each group must also fit `batch_bytes`.
            body: Callback receiving the context and a `DeviceBatch`.

        Raises:
            Error: If a batch is pending, the group size is invalid,
                setup, a read or a transfer fails, or the callback raises.

        Safety:
            Queue every use on `ctx` before returning from `body`. Never
            retain the device buffer. Keep host destinations alive
            through this call.
        """
        self._idle()
        comptime if CAN_BIND:
            var feed: BatchFeed
            if self._feed and self._feed.value()._ctx == ctx:
                feed = self._feed.take()
            else:
                # Release the old slots before reserving more.
                self._feed = None
                feed = BatchFeed(ctx, self)
            # An error drops the feed, including a slot lost to a failed read.
            feed.for_each(self, requests, batch_size, body)
            self._feed = feed^
        else:
            raise Error("No accelerator target")

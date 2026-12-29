"""A byte oracle independent of both Flywheel and io_uring."""

from std.ffi import external_call
from std.math import ceildiv
from std.sys import argv
from std.sys.info import CompilationTarget
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal, assert_raises, assert_true

from flywheel import Batch, BatchReader, ReadMethod, Sample, SampleInfo
from flywheel._batch_history import _CachedReads, _DirectReuse, _Scatter
from flywheel._batch_policy import _Shard


def size(file: Int) -> Int:
    return 0 if file == 0 else 8191 + file * 61


def byte_at(file: Int, pos: Int) -> Byte:
    return Byte(file * 31 + pos * 13 + (pos >> 8))


def write(path: String, file: Int, count: Int) raises:
    var data = List[Byte](length=count, fill_with=lambda i: byte_at(file, i))
    with open(path, "w") as f:
        f.write_all(Span(data))


def opened(mut reader: BatchReader, file: Int) raises -> _Shard:
    """Open a file and describe it as the reader does for its policy."""
    var index = reader._io._open(file)
    guard case .some(ref entry) = reader._io.files[index] else:
        raise Error("Missing file cache entry")
    return reader._io._shard(entry)


def check(batch: Batch[_], requests: ImmSpan[Sample, _]) raises:
    assert_equal(len(batch), len(requests))
    var used = 0
    for i in range(len(batch)):
        var request = requests[i]
        var info = batch.samples[i]
        var n = request.count.or_else(size(request.file))
        assert_equal(info.file, request.file)
        assert_equal(info.offset, request.offset)
        assert_equal(info.count, n)
        assert_equal(info.start, used)
        var data = batch[i]
        assert_equal(len(data), n)
        for j in range(n):
            var expected = byte_at(request.file, request.offset + j)
            if data[j] != expected or batch.bytes[used + j] != expected:
                raise Error(t"sample {i} byte {j} mismatch")
        used += n
    assert_equal(len(batch.bytes), used)


def exercise(paths: List[String], mode: ReadMethod, depth: Int) raises:
    var reader = BatchReader(
        paths.copy(),
        method=mode,
        max_open=3,
        depth=depth,
        batch_bytes=32768,
        max_samples=64,
    )
    with assert_raises():
        _ = reader.finish()
    with assert_raises():
        _ = reader.current()
    # Two files compete for a single cache index. Grouping by file should
    # keep both reads of each file together without changing output order.
    var clash = [
        Sample(1, 7, 3),
        Sample(4, 1, 6),
        Sample(1, 0, 7),
        Sample(4, 1, 0),
    ]
    check(reader.read(clash), clash)
    assert_equal(reader.stats().opens, 2)
    var before = reader.stats().reads
    var empty = List[Sample]()
    check(reader.read(empty), empty)
    var mixed = [
        Sample(1, 13, 4095),
        Sample(1, 4108, 17),
        Sample(0),
        Sample(4),
        Sample(1, 13, 4095),
        Sample(1, 14, 33),
        Sample(2, size(2), 0),
    ]
    check(reader.read(mixed), mixed)
    assert_equal(reader.stats().reads - before, 4)
    var keep = List(reader.current()[3])
    for turn in range(32):
        var requests = List[Sample]()
        for j in range(61):
            var file = 1 + (j * 17 + turn) % (len(paths) - 2)
            var n = (turn * 31 + j * 7) % 512
            requests.append(Sample(file, size(file) - n, n))
        reader.submit(requests)
        with assert_raises():
            reader.submit(mixed)
        check(reader.current(), mixed)
        check(reader.finish(), requests)
        reader.submit(mixed)
        reader.cancel()
        check(reader.current(), requests)
        reader.submit(mixed)
        check(reader.finish(), mixed)
    for i in range(len(keep)):
        assert_equal(keep[i], byte_at(4, i))
    assert_true(reader.stats().peak_pending <= depth)
    for bad in [
        Sample(-1),
        Sample(len(paths)),
        Sample(len(paths) - 1),
        Sample(0, 1, 0),
        Sample(1, -1, 0),
        Sample(1, 0, -1),
        Sample(1, Int.max, 3),
        Sample(1, 1, Int.max),
        Sample(1, size(1), 1),
    ]:
        with assert_raises():
            _ = reader.read([Sample(1), bad])
        with assert_raises():
            _ = reader.current()
        check(reader.read(mixed), mixed)
    with assert_raises():
        _ = reader.read([Sample(1), Sample(1), Sample(1), Sample(1)])
    with assert_raises():
        _ = reader.read(List[Sample](length=65, fill=Sample(0)))
    # Truncate after caching the size, forcing a completion-time failure.
    _ = reader.read([Sample(1)])
    write(paths[1], 1, 7)
    with assert_raises(contains="file 1"):
        _ = reader.read([Sample(2), Sample(1)])
    write(paths[1], 1, size(1))
    check(reader.read(mixed), mixed)
    for _ in range(8):
        var tiny = BatchReader(
            paths.copy(), method=mode, batch_bytes=13, max_open=1, depth=1
        )
        with assert_raises():
            _ = tiny.read([Sample(1)])
        tiny.submit([Sample(2, 1, 13)])
        # Drop with work outstanding.
    print("batches", mode, reader.method(), depth, reader.stats())


def cached_choice() raises:
    for cost in [50, 99, 124, 125, 150]:
        var trial = _CachedReads()
        var last = trial._CHECKS if cost == 50 else (4 if cost < 125 else 2)
        for turn in range(last + 1):
            assert_true(not trial.observe(0, 0))
            var n = trial.samples() - trial.sample
            for i in range(n):
                # Isolated slow batches should not decide a long run.
                var ns = 100 if turn == 0 else cost
                var duration = 10000 if i == n - 2 else ns
                var decide = turn == 0 or turn == last
                assert_equal(
                    trial.observe(100, duration), decide and i == n - 1
                )
        assert_equal(trial.queued, cost == 50)
    # Three close losses followed by a clear win. Keep testing the
    # queue for sustained slowdowns after the workers have settled.
    var late = _CachedReads()
    for ns in [100, 120, 110, 97, 50]:
        var n = late.samples() - late.sample
        for _ in range(n):
            _ = late.observe(100, ns)
    assert_true(late.queued)
    assert_equal(late.slow, 0)
    assert_equal(late.checks, 1)
    late.workers = 1
    assert_equal(late.choose(.pread), ReadMethod.pread)
    late.workers = 2
    assert_equal(late.choose(.mmap), ReadMethod.mmap)
    assert_equal(late.choose(.pread), ReadMethod.uring)
    late.workers = 3
    assert_equal(late.choose(.mmap), ReadMethod.uring)
    # A close startup loss under the sustained limit must not count
    # as a slow average. After the median wins it takes two expensive
    # groups in a row to overturn it.
    var noisy = _CachedReads()
    for turn in range(4):
        var n = noisy.samples() - noisy.sample
        for i in range(n):
            var ns = 100 if turn == 0 else 110
            if turn >= 2:
                ns = 400 if i % 5 == 0 else 80
            _ = noisy.observe(100, ns)
        assert_equal(noisy.queued, turn < 3)

    # A queue can initially win, then stall on a minority of requests.
    # Its median stays favourable even as overall throughput drops.
    var trial = _CachedReads()
    for turn in range(7):
        var n = trial.samples() - trial.sample
        for i in range(n):
            var ns = 100 if not turn else 80
            if (turn == 2 or turn >= 5) and i % 5 == 0:
                ns = 400
            _ = trial.observe(100, ns)
        assert_equal(trial.queued, turn < 6)


def collisions(paths: List[String], mode: ReadMethod) raises:
    # Every file would land at the same index with a modulo-only cache.
    var reader = BatchReader(
        paths.copy(), method=mode, max_open=4, depth=4, batch_bytes=65536
    )
    var group: List[Sample] = [Sample(1), Sample(5), Sample(9), Sample(13)]
    for _ in range(8):
        check(reader.read(group), group)
    assert_equal(reader.stats().opens, 4)
    if mode == .direct or mode == .uring:
        assert_equal(reader.stats().peak_pending, 4)
        # A miss after a full queue must not invalidate any started read.
        group.append(Sample(17))
        check(reader.read(group), group)
        assert_equal(len(reader._io.files), 4)


def evicted_sizes(paths: List[String], mode: ReadMethod) raises:
    var reader = BatchReader(paths.copy(), method=mode, max_open=1)
    for file in [0, 1, 2]:
        var request = [Sample(file)]
        check(reader.read(request), request)
    assert_equal(reader._io.locations[0], Int32(-1))
    assert_equal(reader._io.locations[1], Int32(-1 - size(1)))
    assert_equal(reader._io.locations[2], Int32(0))
    # Even after eviction a truncated file must fail the original
    # whole-file request. A mapped reader checks before dereferencing.
    write(paths[1], 1, 7)
    with assert_raises(contains="file 1"):
        _ = reader.read([Sample(1)])
    with assert_raises():
        _ = reader.current()
    write(paths[1], 1, size(1))
    var mixed = [Sample(1), Sample(0), Sample(1, 17, 8)]
    check(reader.read(mixed), mixed)
    # A size too large for the index must trigger a new probe on reopen.
    guard case .some(ref entry) = reader._io.files[0] else:
        raise Error("Missing file after reopen")
    entry.size = Int(Int32.max)
    assert_equal(entry.evicted(), Int32.min)
    entry.size += 1
    _ = reader.read([Sample(2)])
    assert_equal(reader._io.locations[1], Int32(-1))
    check(reader.read(mixed), mixed)


def callback_hints(paths: List[String]) raises:
    # After the first group the hint window grows from two files to
    # four. Leave the only slot intact on early exit. Never prefetch a
    # group due for a cache probe or exceed either budget.
    var requests = [Sample(i) for i in range(1, 17)]
    for stop, probe, files, depth, opens in [
        (4, 3, 8, 8, 4),
        (8, 2, 8, 8, 8),
        (8, 3, 8, 8, 10),
        (12, 3, 8, 8, 12),
        (12, 4, 8, 8, 16),
        (12, 4, 6, 8, 16),
        (12, 4, 8, 6, 16),
        (12, 4, 4, 8, 16),
        (12, 3, 4, 4, 12),
        (12, 4, 3, 8, 12),
        (12, 4, 8, 3, 12),
    ]:
        var reader = BatchReader(paths.copy(), max_open=files, depth=depth)
        reader._io._fallback(Error("ring denied"))
        reader._io.policy.probe_in = probe
        var seen = 0

        def consume(batch: Batch[_]) raises {imm requests, imm stop, mut seen}:
            check(batch, Span(requests)[seen : seen + 4])
            seen += 4
            if seen == stop:
                raise Error("enough samples")

        with assert_raises(contains="enough samples"):
            reader.for_each(requests, 4, consume)
        assert_equal(seen, stop)
        assert_equal(len(reader._slots), 1)
        assert_true(len(reader._io.files) <= files)
        assert_equal(reader.stats().reads, stop)
        assert_equal(reader.stats().opens, opens)
        assert_true(reader.stats().hints <= opens)
        check(reader.current(), Span(requests)[stop - 4 : stop])
        var next = Span(requests)[stop : stop + 4]
        check(reader.read(next), next)

    # The next four files can open only as capacity becomes available.
    # The current four are still needed at this point.
    for files, depth, spare in [(4, 8, 0), (6, 8, 2), (8, 6, 2), (8, 8, 4)]:
        var partial = BatchReader(paths.copy(), max_open=files, depth=depth)
        partial._io._fallback(Error("ring denied"))
        partial._io.policy.probe_in = 1
        assert_true(partial._io.hint_files(Span(requests)[:2]))
        var covered, first, total = partial._io.hint_prefix(
            Span(requests)[:4], Span(requests)[4:8], 2
        )
        assert_true(covered)
        assert_equal(first, spare)
        assert_equal(total, 4)
        assert_equal(partial.stats().opens, 4 + spare)

    # A mixed next group keeps the ordinary hint order, even when
    # only whole files would fit the early prefix.
    var reader = BatchReader(paths.copy(), max_open=8, depth=8)
    reader._io._fallback(Error("ring denied"))
    reader._io.policy.probe_in = 8
    requests[7] = Sample(8, 0, 3)
    var group = Span(requests)[:4]
    var current, early, ahead = reader._io.hint_prefix(
        group, Span(requests)[4:8], 0
    )
    assert_true(current)
    assert_equal(early, 0)
    assert_equal(ahead, 0)
    assert_equal(reader.stats().opens, 4)

    # Account for the prefix against batch_bytes when hinting the rest.
    var tiny = BatchReader(
        paths.copy(), max_open=4, depth=4, batch_bytes=size(1) + size(2)
    )
    tiny._io._fallback(Error("ring denied"))
    assert_true(tiny._io.hint_files(group[:2]))
    var before = tiny.stats().hint_bytes
    _ = tiny._io.hint_files(group, skip=2)
    assert_equal(tiny.stats().hint_bytes, before)
    assert_equal(tiny.stats().opens, 3)
    with assert_raises(contains="sample 2"):
        _ = tiny.read(group)
    check(tiny.read(group[:2]), group[:2])


def hint_eviction(paths: List[String]) raises:
    # File 1 is the next eviction candidate. The second group of
    # hints opens file 2 before the last read of file 1. Its handle
    # can now occupy the cache slot used for the previous two reads.
    var reader = BatchReader(paths.copy(), max_open=2, depth=2)
    reader._io._fallback(Error("ring denied"))
    reader._io.policy.probe_in = 8
    var prime = [Sample(1), Sample(3)]
    check(reader.read(prime), prime)
    var requests = [
        Sample(1, 0, 3),
        Sample(1, 17, 3),
        Sample(1, 34, 3),
        Sample(2, 51, 3),
    ]
    check(reader.read(requests), requests)
    assert_equal(reader.stats().opens, 4)


def fallback(paths: List[String]) raises:
    # Exercise the restricted-container path even on machines with rings.
    var reader = BatchReader(
        paths.copy(), max_open=3, depth=2, batch_bytes=32768
    )
    reader._io._fallback(Error("ring denied"))
    reader._io.policy.probe_in = 8
    var loose = [Sample(1), Sample(0), Sample(2), Sample(3)]
    # An early hint must fit in one group and leave indexed requests to
    # their usual scheduling path. It never writes a payload.
    assert_true(not reader._io.hint_files(loose))
    assert_true(not reader._io.hint_files([Sample(1), Sample(2, 0, 7)]))
    assert_equal(reader.stats().opens, 0)
    check(reader.read(loose), loose)
    assert_equal(reader.method(), ReadMethod.pread)
    assert_equal(reader.fallback_reason().value(), "ring denied")
    assert_equal(reader.stats().opens, 4)
    assert_equal(reader.stats().reads, 3)
    assert_true(reader.stats().hints <= 3)
    var group = [
        Sample(3, 5, 33),
        Sample(1, 0, 57),
        Sample(3, 38, 4),
        Sample(2, 0, 0),
        Sample(1, 13, 4096),
    ]
    reader.submit(group)
    check(reader.current(), loose)
    check(reader.finish(), group)
    for bad in [Sample(-1), Sample(1, Int.max, 1), Sample(1, 1, Int.max)]:
        with assert_raises(contains="sample 1"):
            _ = reader.read([Sample(1), bad])
        check(reader.read(group), group)
    assert_equal(reader.stats().peak_pending, 0)

    var tiny = BatchReader(paths.copy(), max_open=2, depth=4)
    tiny._io._fallback(Error("ring denied"))
    assert_true(not tiny._io.hint_files(Span(loose)[:3]))
    tiny._io.policy.probe_in = 1
    assert_true(not tiny._io.hint_files(Span(loose)[:2], after=2))
    assert_equal(tiny.stats().opens, 0)
    var bounded = BatchReader(paths.copy(), max_samples=2)
    bounded._io._fallback(Error("ring denied"))
    bounded._io.hint_following(loose)
    bounded._io.hint_following([Sample(1), Sample(2, 0, 3)])
    tiny._io.hint_following(loose)
    var before = reader.stats().opens
    reader._io.hint_following([Sample(7), Sample(8), Sample(9)])
    assert_equal(reader.stats().opens, before)
    assert_equal(bounded.stats().opens, 0)
    assert_equal(tiny.stats().opens, 0)
    var explicit = BatchReader(paths.copy(), method=.pread)
    explicit._io.hint_following(loose)
    assert_equal(explicit.stats().opens, 0)
    comptime if CompilationTarget.is_linux():
        var upcoming = BatchReader(paths.copy(), max_open=4, depth=4)
        upcoming._io._fallback(Error("ring denied"))
        var next = Span(loose)[:2]
        assert_true(not upcoming._io.hint_files(next, after=2))
        upcoming._io.policy.probe_in = 1
        assert_true(upcoming._io.hint_files(next, after=2))
        assert_equal(upcoming.stats().reads, 0)
        # File zero is empty. A refused hint contributes no bytes.
        assert_equal(
            upcoming.stats().hint_bytes, upcoming.stats().hints * size(1)
        )
        assert_true(tiny._io.hint_files(Span(loose)[:2]))
        assert_equal(tiny.stats().opens, 2)
        assert_equal(tiny.stats().reads, 0)

    # Repeated access to a nearby part of each shard lets normal kernel
    # readahead build up. A dispersed group still benefits from hints.
    var scans = BatchReader(paths.copy(), depth=8)
    scans._io._fallback(Error("ring denied"))
    scans._io.policy.probe_in = 8
    var stream = [
        Sample(1, 0, 512),
        Sample(2, 0, 512),
        Sample(1, 512, 512),
        Sample(2, 512, 512),
        Sample(1, 1280, 512),
    ]
    for pos in [448, 512, 1024]:
        stream[2].offset = pos
        assert_true(not scans._io.policy.needs_hints(stream))
        check(scans.read(stream), stream)
    assert_equal(scans.stats().hints, 0)
    assert_equal(scans.stats().hint_bytes, 0)
    stream[4].offset = 7168
    assert_true(scans._io.policy.needs_hints(stream))
    stream[2].offset = 4096
    assert_true(scans._io.policy.needs_hints(stream))
    check(scans.read(stream), stream)
    assert_equal(scans.stats().hint_bytes, 512 * scans.stats().hints)
    stream[0].offset = 6144
    assert_true(scans._io.policy.needs_hints(stream))
    check(scans.read(stream), stream)
    stream[0].offset = Int.min
    with assert_raises(contains="sample 0"):
        _ = scans.read(stream)


def scattered(paths: List[String], mode: ReadMethod) raises:
    # Sort hints in file order. Even a partially merged group must write
    # directly to the correct disjoint sample positions.
    var reader = BatchReader(
        paths.copy(), method=mode, depth=2, batch_bytes=32768
    )
    var group: List[Sample] = [
        Sample(1, 2000, 5120),
        Sample(1, 0, 4096),
        Sample(1, 4096, 12),
        Sample(1, 3, 10),
        Sample(1, 0, 4096),
        Sample(1, 8192, 0),
    ]
    var stats = reader.stats()
    reader._io.policy.alignment = 512
    assert_equal(
        reader._io.policy._cold(group, 5120, paths[1], stats), ReadMethod.uring
    )
    assert_true(reader._io.policy.advise)
    reader._io.policy.probe_in = 8
    reader.submit(group)
    reader.cancel()
    check(reader.read(group), group)
    assert_true(reader.stats().peak_pending <= 2)
    assert_equal(reader.stats().opens, 1)
    group.append(Sample(1, size(1), 1))
    with assert_raises(contains="sample 6"):
        _ = reader.read(group)
    check(reader.read(Span(group)[:6]), Span(group)[:6])


def scoped(paths: List[String], mode: ReadMethod) raises:
    var reader = BatchReader(
        paths.copy(), method=mode, max_open=2, depth=2, max_samples=3
    )
    var requests = [Sample(i % 7, 0, i % 7) for i in range(47)]
    var seen = 0
    var stop = False

    def consume(batch: Batch[_]) raises {mut seen, imm}:
        var end = min(seen + 3, len(requests))
        check(batch, Span(requests)[seen:end])
        seen = end
        if stop:
            raise Error("early exit")

    with assert_raises(contains="batch_size"):
        reader.for_each(requests, 4, consume)
    with assert_raises(contains="batch_size"):
        reader.for_each(requests, 0, consume)
    reader.submit(Span(requests)[:3])
    with assert_raises(contains="finish"):
        reader.for_each(requests, 3, consume)
    reader.cancel()
    reader.for_each(Span(requests)[:0], 3, consume)
    assert_equal(seen, 0)
    stop = True
    with assert_raises(contains="early exit"):
        reader.for_each(requests, 3, consume)
    assert_equal(seen, 3)
    assert_true(not reader._pending)
    for i in range(len(reader._slots)):
        assert_equal(reader._slots[i].storage.count(), 1)
    stop = False
    seen = 0
    var original = requests[8]
    requests[8] = Sample(len(paths))
    with assert_raises(contains="invalid file"):
        reader.for_each(requests, 3, consume)
    assert_equal(seen, 6)
    requests[8] = original
    for _ in range(3):
        seen = 0
        reader.for_each(requests, 3, consume)
        assert_equal(seen, len(requests))
        check(reader.current(), Span(requests)[45:])
    assert_equal(len(reader._slots), 2 if reader._io.queue else 1)


def cold_ranges(paths: List[String]) raises:
    var reader = BatchReader(paths.copy())
    ref policy = reader._io.policy
    var stats = reader.stats()
    var pages = [Sample(1, 0, 4096), Sample(1, 65536, 4096)]
    var run = [Sample(1, 0, 32768), Sample(1, 32768, 32768)]
    var large = [Sample(1, i * 4096, 4096) for i in range(128)]
    policy.alignment = 512
    assert_equal(policy._cold(pages, 4096, paths[1], stats), ReadMethod.direct)
    assert_equal(policy._cold(run, 32768, paths[1], stats), ReadMethod.pread)
    assert_equal(policy._cold(large, 4096, paths[1], stats), ReadMethod.direct)
    large[3].offset = Int.min
    assert_equal(policy._cold(large, 4096, paths[1], stats), ReadMethod.pread)
    large[3].offset = 3 * 4096
    var tiny = [Sample(1, 4, 777), Sample(1, 2048, 808)]
    assert_equal(policy._cold(tiny, 777, paths[1], stats), ReadMethod.uring)
    assert_true(not policy.advise)
    policy.alignment = 4096
    assert_equal(policy._cold(pages, 4096, paths[1], stats), ReadMethod.uring)
    assert_equal(policy._cold(run, 32768, paths[1], stats), ReadMethod.pread)
    assert_equal(policy._cold(large, 4096, paths[1], stats), ReadMethod.uring)
    pages[0].offset = 1
    assert_equal(policy._cold(pages, 4096, paths[1], stats), ReadMethod.direct)
    var pairs = [Sample(1, (i * 331 % 512) * 8192, 8192) for i in range(32)]
    assert_equal(policy._cold(pairs, 8192, paths[1], stats), ReadMethod.direct)
    assert_equal(
        policy._cold(pairs, 8192, paths[1], stats, allow_scatter=True),
        ReadMethod.uring,
    )
    assert_true(policy.advise)
    policy.advise = False
    for alignment, depth, offset in [
        (512, 32, 0),
        (4096, 16, 0),
        (4096, 32, 3),
    ]:
        policy.alignment = alignment
        policy.depth = depth
        pairs[0].offset = offset
        assert_equal(
            policy._cold(pairs, 8192, paths[1], stats, allow_scatter=True),
            ReadMethod.direct,
        )
        assert_true(not policy.advise)


def cold_shuffle(path: String) raises:
    # Inject a cold decision so this also runs with a warm fixture and
    # on filesystems whose direct reads need only sector alignment.
    comptime page = _Scatter.PAGE
    comptime size = 17 * 64 * page - 37
    write(path, 0, size)
    var starts = [Sample(0, i * page, 512) for i in range(32)]
    assert_true(not _Scatter.dispersed(starts, size))
    for i in [3, 10]:
        starts[i].offset += size // 2
    assert_true(_Scatter.dispersed(starts, size))
    starts[12].offset = Int.min
    assert_true(not _Scatter.dispersed(starts, size))
    for blocks in [1, _Scatter.PER_GROUP]:
        check_shuffle(path, size, blocks * _Scatter.BLOCK)
        check_shuffle(path, size, blocks * _Scatter.BLOCK, subpage=True)
    exact_hints(path, size)
    indexed_revisit(path)
    localized_shuffle(path, size)


def indexed_revisit(path: String) raises:
    # Isolate the initial decision from page residency on a warm fixture.
    for alignment, width, count, groups in [
        (512, 65536, 64, 1),
        (512, 32768, 64, 2),
        (512, 7168, 64, 1),
        (4096, 65536, 64, 4),
        (4096, 8192, 128, 2),
        (512, 8192, 32, 8),
        (512, 8192, 8, 8),
        (512, 65536, 128, 1),
    ]:
        var reader = BatchReader([path.copy()])
        var shard = opened(reader, 0)
        reader._io.policy.alignment = alignment
        var group = [
            Sample(0, (i * 13 % 64) * width, width) for i in range(count)
        ]
        assert_equal(
            reader._io.policy._direct_method(
                group, shard, width, scattered_shard=True
            ),
            ReadMethod.pread,
        )
        assert_equal(reader._io.policy.probe_in, groups - 1)
        assert_true(reader._io.policy.advise)
    var reader = BatchReader([path.copy()])
    var shard = opened(reader, 0)
    var requests = [Sample(0, (i * 5 % 256) * 8192, 8192) for i in range(256)]
    var first = Span(requests)[:64]
    _ = reader._io.policy._direct_method(
        first, shard, 8192, scattered_shard=True
    )
    # read() also plans the first group. Count it in the injected decision.
    reader._io.policy.probe_in += 1
    for i in range(0, 192, 64):
        var group = Span(requests)[i : i + 64]
        check(reader.read(group), group)
        assert_equal(reader.method(), ReadMethod.pread)
    assert_equal(reader._io.policy.probe_in, 1)
    assert_true(not reader._io.policy.revisited(first, reader.method()))
    assert_equal(reader._io.policy.probe_in, 0)
    check(reader.read(first), first)


def exact_hints(path: String, size: Int) raises:
    # Force the page-aligned policy even with smaller direct sectors.
    var reader = BatchReader([path.copy()], method=.uring)
    reader._io.policy.scatter = _Scatter(size)
    reader._io.policy.alignment = _Scatter.PAGE
    reader._io.policy.advise = True
    for group in range(2):
        var requests = [
            Sample(0, (i * 2 + group) * _Scatter.PAGE, 513)
            for i in reversed(range(64))
        ]
        requests.append(Sample(0, size, 0))
        check(reader.read(requests), requests)
        var stats = reader.stats()
        assert_true(stats.hints <= (group + 1) * 64)
        assert_equal(stats.hint_bytes, stats.hints * 513)
        if group == 1:
            # A short loop gets an early cache check just once.
            reader._io.policy.probe_in = 29
            check(reader.read(requests), requests)
            assert_equal(reader._io.policy.probe_in, 0)
            assert_true(not reader._io.policy.advise)
            reader._io.policy.probe_in = 7
            check(reader.read(requests), requests)
            assert_equal(reader._io.policy.probe_in, 7)
    var ranges = [Sample(0, 0, 17), Sample(0, 73, 1)]
    var order = [0, 1]
    var refused = reader.stats()
    _Scatter.hint_ranges(-1, size, ranges, order, refused)
    assert_equal(refused.hints, reader.stats().hints)
    assert_equal(refused.hint_bytes, reader.stats().hint_bytes)


def short_shuffle(pages_per_record: Int) raises:
    comptime page = _Scatter.PAGE
    var history = _Scatter(4096 * page)
    var width = page * pages_per_record
    var pairs = 2048 // pages_per_record
    for group in range(17):
        # Disperse pairs of neighbouring records across the file.
        # After sixteen groups 25% of the pages hold a record start.
        # The records themselves cover 25% or 50% of the file.
        var samples = List[SampleInfo]()
        for i in range(64):
            var pair = ((group * 32 + i // 2) * 1031) % pairs
            var offset = (pair * 2 + i % 2) * width
            samples.append(SampleInfo(0, offset, i * width, width))
        var limit, pages = history._budget(samples)
        if group < 8:
            assert_equal(limit, 0)
        else:
            assert_true(limit > 0)
            assert_equal(pages, 48 if group < 16 else 2)


def quarter_pass(path: String) raises -> Tuple[BatchReader, List[Sample]]:
    # A scattered quarter of this shard touches at most 38 of the 128
    # pages in each area. Force the same history on any buffered ring.
    comptime page = _Scatter.PAGE
    comptime length = 4096 * page
    write(path, 0, length)
    var reader = BatchReader(
        [path.copy()], method=.uring, batch_bytes=512 << 10
    )
    reader._io.policy.scatter = _Scatter(length)
    var requests = List[Sample](capacity=1024)
    for i in range(1024):
        var pair = (i // 2 * 1031) % 2048
        requests.append(Sample(0, (pair * 2 + i % 2) * page, page))
    return reader^, requests^


def hint_budget() raises:
    comptime page = _Scatter.PAGE
    var history = _Scatter(4096 * page)
    history.seen = 1024
    assert_equal(history._broad_budget(0), 0)
    assert_true(history._broad_budget(1) < _Scatter.BLOCK)
    assert_equal(history._broad_budget(64), 512 * page)
    history.hinted = _Scatter.BLOCK
    assert_equal(history._broad_budget(64), 384 * page)
    assert_equal(history._broad_budget(1), 0)
    assert_equal(
        history._broad_budget(Int.max), _Scatter.PER_GROUP * _Scatter.BLOCK
    )
    history.hinted = history.size - _Scatter.BLOCK
    assert_equal(history._broad_budget(511), 120 * page)
    assert_true(history._broad_budget(512) >= _Scatter.BLOCK)


def partial_pass(path: String) raises:
    var reader, requests = quarter_pass(path)
    var seen = 0

    def consume(batch: Batch[_]) raises {mut seen, imm requests}:
        check(batch, Span(requests)[seen : seen + 32])
        seen += len(batch)

    reader.for_each(requests, 32, consume)
    assert_equal(seen, len(requests))
    assert_equal(reader.stats().hint_bytes, 0)


def localized_shuffle(path: String, size: Int) raises:
    comptime page = _Scatter.PAGE
    var reader = BatchReader([path.copy()], method=.uring)
    reader._io.policy.scatter = _Scatter(size)
    for group in range(8):
        var requests = [
            Sample(0, (group * 128 + i) * page, 1280) for i in range(32)
        ]
        check(reader.read(requests), requests)
    assert_equal(reader.stats().hint_bytes, 0)
    # These three areas now have 48, 47 and 33 known starts. Only the
    # first qualifies. A filesystem can refuse advice altogether.
    var next = [Sample(0, (32 + i) * page, 1280) for i in range(16)]
    for i in range(15):
        next.append(Sample(0, (164 + i) * page, 1280))
    next.append(Sample(0, 291 * page, 1280))
    check(reader.read(next), next)
    guard case .some(ref history) = reader._io.policy.scatter else:
        raise Error("Lost the localized history")
    assert_true(not history.areas[1].hinted and not history.areas[2].hinted)
    assert_equal(reader.stats().hints, Int(history.areas[0].hinted))
    assert_equal(
        reader.stats().hint_bytes, reader.stats().hints * _Scatter.BLOCK
    )
    if not reader.stats().hints:
        _ = reader._io._advise(next, 0, 0, False)
        assert_equal(reader.stats().hints, 0)

    reader._io.policy.scatter = _Scatter(size)
    reader._io.policy.advise = True
    var shorts = [Sample(0, i * page, 256) for i in range(32)]
    check(reader.read(shorts), shorts)
    assert_true(reader._io.policy.advise)
    check(reader.read(shorts), shorts)
    assert_true(not reader._io.policy.advise)
    var hints = reader.stats().hints
    check(reader.read(shorts), shorts)
    assert_equal(reader.stats().hints, hints)


def check_shuffle(
    path: String, size: Int, capacity: Int, *, subpage: Bool = False
) raises:
    comptime page = _Scatter.PAGE
    var width = 1024 if subpage else page
    var reader = BatchReader([path.copy()], method=.uring, batch_bytes=capacity)
    # A refused group must release each selected area for a later retry.
    # Include the partial block at the end of the file.
    var denied = _Scatter(size, subpage=subpage)
    var last = len(denied.areas) - 1
    var ids = [last - i for i in range(_Scatter.PER_GROUP)]
    for i in ids:
        denied.areas[i].hinted = True
    var stats = reader.stats()
    assert_true(not denied._warm(-1, ids, stats))
    for i in ids:
        assert_true(not denied.areas[i].hinted)
    assert_equal(stats.hint_bytes, 0)
    assert_equal(stats.hints, 0)
    reader._io.policy.scatter = _Scatter(size, subpage=subpage)
    for group in range(17):
        var sparse = [
            Sample(0, (group * 32 + j) * 2 * page, width) for j in range(32)
        ]
        check(reader.read(sparse), sparse)
    assert_equal(reader.stats().hint_bytes, 0)
    reader._io.policy.scatter = _Scatter(size, subpage=subpage)
    for group in range(17):
        # Permute adjacent pairs, including the final short page.
        var requests: List[Sample] = [Sample(0, size, 0)]
        for i in range(group * 64, (group + 1) * 64):
            var start = (i // 2 * 107 % 544 * 2 + i % 2) * page
            requests.append(Sample(0, start, min(width, size - start)))
        var before = reader.stats().hint_bytes
        check(reader.read(requests), requests)
        var after = reader.stats().hint_bytes
        assert_true(after - before <= capacity)
        if after > before:
            var early = size - after < _Scatter.BLOCK
            assert_equal(reader._io.policy.probe_in, 2 if early else 31)
        # Sub-page histories need starts on three quarters of the pages.
        if group < (12 if subpage else 8):
            assert_equal(after, 0)
        reader.submit(requests)
        reader.cancel()
        check(reader.current(), requests)
        assert_equal(reader.stats().hint_bytes, after)
        if group == 8:
            # A dense prefix alone must not qualify a later fixed stride.
            var sparse = [
                Sample(0, i % 17 * 64 * page, width) for i in range(32)
            ]
            check(reader.read(sparse), sparse)
            requests[len(requests) - 1] = Sample(0, size, 1)
            with assert_raises(contains="sample 64"):
                reader.submit(requests)
            check(reader.current(), sparse)
            assert_equal(reader.stats().hint_bytes, after)
    guard case .some(ref history) = reader._io.policy.scatter else:
        raise Error("Lost the cold history")
    var bytes = 0
    var hints = 0
    for i in range(len(history.areas)):
        if history.areas[i].hinted:
            var count = min(_Scatter.BLOCK, size - i * _Scatter.BLOCK)
            bytes += count
            hints += ceildiv(count, 128 << 10) if subpage else 1
    assert_equal(reader.stats().hint_bytes, bytes)
    assert_equal(reader.stats().hints, hints)
    if not bytes:
        # Refusal of the underlying advice is allowed. Check that the
        # filesystem also refuses ordinary hints for this file.
        var probe = [Sample(0, 0, page), Sample(0, page, page)]
        _ = reader._io._advise(probe, 0, 0, False)
        assert_equal(reader.stats().hints, 0)


def reuse_history() raises:
    var history = _DirectReuse()
    var first = Sample(0, 0, 4096)
    assert_true(not history.track(first, 65537))
    assert_equal(len(history.bits), 0)
    assert_true(history.track(first, 65536))
    assert_equal(len(history.bits), 1024)
    var group = [Sample(0, i * 4096, 4096) for i in [0, 63, 64, 65535]]
    var parts = [SampleInfo(0, r.offset, 0, 4096) for r in group]
    assert_true(not history.repeated(group))
    history.mark(parts)
    assert_true(history.repeated(group))
    assert_true(not history.seen(Sample(0)))
    assert_true(not history.seen(Sample(1, 0, 4096)))
    for offset in [Int.min, -1, 65536 * 4096, Int.max]:
        assert_true(not history.seen(Sample(0, offset, 4096)))
    group[0] = Sample(0, 9 * 4096, 4096)
    assert_true(history.repeated(group))
    group[1] = Sample(0, 7 * 4096, 4096)
    assert_true(not history.repeated(group))
    history.start_buffering()
    assert_true(not history.seen(first))
    assert_true(not history.track(first, 1))


def direct_revisit(paths: List[String]) raises:
    var group = [Sample(i) for i in range(1, 5)]
    var explicit = BatchReader(paths.copy(), method=.direct)
    for _ in range(3):
        check(explicit.read(group), group)
    assert_equal(explicit.method(), ReadMethod.direct)
    assert_equal(explicit.stats().hints, 0)

    # Supply the initial decisions even on a fixture cached by the writer.
    var reader = BatchReader(paths.copy(), max_open=8)
    var shard = opened(reader, 1)
    for n in [4095, 131073, 1 << 20]:
        assert_equal(
            reader._io.policy._direct_method(
                group, shard, n, scattered_shard=False
            ),
            ReadMethod.direct,
        )
    assert_true(not reader._io.policy.advise)
    assert_equal(
        reader._io.policy._direct_method(
            group, shard, 8192, scattered_shard=False
        ),
        ReadMethod.pread,
    )
    assert_true(reader._io.policy.advise)
    reader._io.policy.probe_in = 31
    assert_true(not reader._io.hint_files(group, after=len(group)))
    check(reader.read(group), group)
    reader._io._switch(.direct)
    reader._io.policy.advise = False
    var next = [Sample(i) for i in range(5, 9)]
    check(reader.read(next), next)
    assert_equal(reader.method(), ReadMethod.direct)
    # The repeat can switch methods before discovering a bad last file.
    with assert_raises(contains="sample 3"):
        reader.submit([Sample(7), Sample(6), Sample(2), Sample(-1)])
    check(reader.current(), next)
    if reader._io.policy.reuse:
        assert_equal(reader.method(), ReadMethod.pread)
    else:
        # If the first page was evicted or the probe failed, keep direct.
        assert_equal(reader.method(), ReadMethod.direct)
    reader.submit(group)
    reader.cancel()
    check(reader.current(), next)
    check(reader.read(group), group)


def mapping(paths: List[String]) raises:
    # Even a tiny budget must cover a sample that straddles a page.
    var page = Int(external_call["getpagesize", Int32]())
    var small = BatchReader(
        paths.copy(), method=.mmap, batch_bytes=37, max_open=1
    )
    for file in [1, 2, 1]:
        for offset in [0, min(page - 1, 4095), size(file) - 37, 17]:
            var group = [Sample(file, offset, 37)]
            check(small.read(group), group)
            ref mapped = small._io.mapping.value()
            assert_equal(mapped.file, file)
            assert_true(mapped.region[].length < 32 * 37 + page)
    assert_equal(small.stats().borrowed_bytes, 3 * 4 * 37)
    var reader = BatchReader([paths[1].copy()], method=.mmap)
    var requests = [Sample(0, i * 31, 57) for i in range(32)]
    var kept = List(reader.read(requests).bytes)
    write(paths[1], 1, 0)
    with assert_raises(contains="size changed"):
        _ = reader.read(requests)
    with assert_raises():
        _ = reader.current()
    write(paths[1], 1, size(1))
    assert_equal(List(reader.read(requests).bytes), kept)
    assert_equal(reader.stats().opens, 1)


def mapped_view(paths: List[String]) raises:
    var reader = BatchReader(
        paths.copy(), method=.mmap, max_open=1, batch_bytes=37
    )
    var first = [Sample(0), Sample(1, 2021, 16), Sample(1, 2037, 21)]
    var second = [Sample(2, 15, 36)]
    var batch = reader.read(first)
    check(batch, first)
    guard case .some(ref mapped) = reader._io.mapping else:
        raise Error("Missing mapped source")
    assert_equal(
        Int(batch.bytes.unsafe_ptr()),
        mapped.region[].address + 2021 - mapped.start,
    )
    assert_equal(mapped.region.count(), 2)
    # Evict both the source mapping and descriptor. The completed slot
    # must keep its own read-only view, even on a failed submission.
    reader.submit(second)
    check(reader.current(), first)
    reader.cancel()
    assert_true(not reader._slots[1].source)
    check(reader.current(), first)
    with assert_raises(contains="sample 1"):
        reader.submit([Sample(3, 37, 1), Sample(-1)])
    check(reader.current(), first)
    reader.submit(second)
    check(reader.finish(), second)
    assert_true(not reader._slots[0].source)
    assert_equal(reader.stats().borrowed_bytes, 37 + 2 * 36)
    # Reuse the slot for packed copies and then an empty file.
    var split = [Sample(1, 9, 18), Sample(1, 0, 19)]
    check(reader.read(split), split)
    assert_equal(reader.stats().mapped_bytes, 1 + 37)
    assert_true(not reader._slots[1].source)
    var empty = [Sample(0)]
    check(reader.read(empty), empty)


def cached_pipeline(path: String) raises:
    # Cross both method trials and a short tail. No particular decision
    # is required on a host without cache probes or a working queue.
    comptime width = 32 << 10
    write(path, 0, 64 * width)
    # Both plans start with a jump. Only the second has enough independent
    # reads for an early switch. The estimate is capped by depth.
    var runs = [Sample(0, (i + 63) % 64 * width, width) for i in range(48)]
    var jumps = [Sample(0, i * 7 % 64 * width, width) for i in range(48)]
    var wide = BatchReader([path.copy()], batch_bytes=48 * width)
    assert_equal(wide._io.policy._prefix(runs, 64 * width), (2, 0, 64 * width))
    assert_equal(
        wide._io.policy._prefix(jumps, 64 * width), (48, 0, 64 * width)
    )
    var limited = BatchReader([path.copy()], depth=3)
    assert_equal(limited._io.policy._prefix(jumps, 64 * width)[0], 3)
    assert_equal(
        wide._io.policy._prefix([Sample(0, Int.max, 1)], 64 * width)[0], 0
    )
    wide.submit(jumps)
    check(wide.finish(), jumps)
    wide.submit(runs)
    check(wide.current(), jumps)
    check(wide.finish(), runs)
    var incremental = BatchReader([path.copy()], batch_bytes=2 * width)
    for i in range(4):
        var one = [Sample(0, i * 2 * width, 2 * width)]
        check(incremental.read(one), one)
    assert_equal(incremental.method(), ReadMethod.pread)
    assert_equal(incremental.stats().reads, 4)
    var scan = BatchReader([path.copy()], batch_bytes=4 * width)
    for pos in range(0, 8 * width, 4 * width):
        var run = [Sample(0, pos + i * width, width) for i in range(4)]
        check(scan.read(run), run)
    assert_equal(scan.stats().reads, 2)
    if scan.method() == .mmap:
        assert_equal(scan.stats().borrowed_bytes, 8 * width)

    # A refused ring still leaves both synchronous methods available.
    # Retry neither the ring nor a mapping that has itself failed.
    var blocked = BatchReader([path.copy()], batch_bytes=48 * width)
    blocked._io.policy.probe_in = 31
    blocked._io._fallback(Error("ring denied"))
    blocked.submit(jumps)
    check(blocked.finish(), jumps)
    assert_true(not blocked._io.queue)
    if scan.method() == .mmap:
        assert_equal(blocked.method(), ReadMethod.mmap)
        assert_equal(blocked.stats().mapped_bytes, 48 * width)
        var consecutive = [Sample(0, i * width, width) for i in range(4)]
        check(blocked.read(consecutive), consecutive)
        assert_equal(blocked.stats().borrowed_bytes, 4 * width)
        blocked._io._fallback(Error("map denied"))
        check(blocked.current(), consecutive)
        blocked.submit(jumps)
        check(blocked.finish(), jumps)
        assert_equal(blocked.method(), ReadMethod.pread)
        assert_equal(blocked.fallback_reason().value(), "map denied")

    var requests = [
        Sample(0, i * 3 % 8 * width, width) for i in range(8 * 72 + 3)
    ]
    var reader = BatchReader([path.copy()], batch_bytes=8 * width)
    var seen = 0

    def consume(batch: Batch[_]) raises {mut seen, imm requests}:
        var end = min(seen + 8, len(requests))
        check(batch, Span(requests)[seen:end])
        seen = end

    reader.for_each(requests, 8, consume)
    assert_equal(seen, len(requests))
    assert_true(len(reader._slots) <= 2)
    check(reader.current(), Span(requests)[seen - 3 :])
    assert_equal(reader.stats().bytes, len(requests) * width)
    assert_equal(reader._slots[0].storage.count(), 1)


def million_records(paths: List[String]) raises:
    # A million indexed samples. Neither reader nor caller retains an epoch.
    var reader = BatchReader(paths.copy(), max_samples=256, batch_bytes=256)
    var requests = [Sample(1, i, 1) for i in range(256)]
    var capacity = 0
    for step in range(4096):
        var offset = step % 1024
        for i in range(len(requests)):
            requests[i].offset = offset + i
        var batch = reader.read(requests)
        if step == 0:
            capacity = reader._slots[0].samples.capacity()
        assert_equal(len(batch.bytes), 256)
        assert_equal(len(batch), 256)
        for i in range(256):
            if batch[i][0] != byte_at(1, offset + i):
                raise Error("wrong byte in long run")
    assert_equal(reader.stats().reads, 4096)
    assert_equal(reader.stats().opens, 1)
    assert_equal(len(reader._slots), 1)
    assert_equal(reader._slots[0].samples.capacity(), capacity)
    assert_equal(reader._slots[0].storage.count(), 1)


def main() raises:
    var tmp = TemporaryDirectory()
    try:
        var paths = List[String]()
        for i in range(41):
            # Exercise catalogue paths larger than inline string storage.
            var path = String(
                t"{tmp.name}/long-file-name-for-repeated-opens-{i}"
            )
            write(path, i, size(i))
            paths.append(path^)
        paths.append(String(t"{tmp.name}/missing"))
        with assert_raises(contains="file 1: path contains a NUL"):
            _ = BatchReader([paths[0].copy(), String(paths[1], "\x00suffix")])
        # Also instantiate stdlib lseek beside the reader on a cross build.
        with open(paths[1], "r") as f:
            assert_equal(Int(f.seek(0, 2)), size(1))
        cached_choice()
        short_shuffle(1)
        short_shuffle(2)
        hint_budget()
        comptime if CompilationTarget.is_linux():
            callback_hints(paths)
            hint_eviction(paths)
        fallback(paths)
        cold_ranges(paths)
        reuse_history()
        mapping(paths)
        mapped_view(paths)
        cached_pipeline(String(t"{tmp.name}/pipeline"))
        million_records(paths)
        for bad in [0, -1, Int.max]:
            with assert_raises():
                _ = BatchReader([], batch_bytes=bad)
            with assert_raises():
                _ = BatchReader([], max_samples=bad)
            with assert_raises():
                _ = BatchReader([], max_open=bad)
            with assert_raises():
                _ = BatchReader([], depth=bad)
        var modes: List[ReadMethod] = [.auto, .pread, .mmap]
        for arg in argv()[1:]:
            modes.append(ReadMethod.parse(arg))
        for mode in modes:
            if mode == .uring:
                cold_shuffle(String(t"{tmp.name}/shuffle"))
                partial_pass(String(t"{tmp.name}/partial"))
            if mode == .direct:
                direct_revisit(paths)
            collisions(paths, mode)
            evicted_sizes(paths, mode)
            scoped(paths, mode)
            if mode != .direct:
                scattered(paths, mode)
            for depth in [1, 16]:
                exercise(paths, mode, depth)
    finally:
        tmp.__exit__()

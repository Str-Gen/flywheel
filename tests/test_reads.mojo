"""A broken completion wait must leave storage in the queue."""

from std.ffi import external_call
from std.memory import ArcPointer
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal, assert_raises, assert_true

from flywheel import BatchReader, FileWindows, ReadMethod, Sample
from flywheel._batch_policy import _Shard
from flywheel._posix import Region, cache_visible, hint_pages, resident
from flywheel._reads import OpenFile, Reads, _Loan
from io_uring import Finished, ReadQueue


def broken(mut queue: ReadQueue[_Loan]) raises -> Optional[Finished[_Loan]]:
    raise Error("injected wait failure")


def partial_cache(path: String) raises:
    # A cached first page doesn't imply the rest of a sparse file is hot.
    with open(path, "w") as f:
        f.write("a")
        _ = f.seek(1 << 20)
        f.write("b")
    check_residency(OpenFile(path))


def check_residency(file: OpenFile) raises:
    var size = file.size()
    assert_true(not hint_pages(file.fd(), 0, 0))
    assert_true(not hint_pages(file.fd(), 0, -1))
    var region = Region(file.fd(), size)
    assert_true(not resident(region, -1))
    assert_true(not resident(region, size))
    assert_true(not resident(region, 0, size + 1))
    if resident(file.fd(), 0).or_else(False) and not resident(
        file.fd(), 65536
    ).or_else(True):
        assert_equal(resident(file.fd(), 0, size).value(), False)
        assert_equal(resident(file.fd(), 0, 1).value(), True)
        assert_equal(resident(file.fd(), 1 << 20, size).value(), True)
        assert_equal(resident(region, 0, size).value(), False)
        assert_equal(resident(region, 1).value(), True)
        assert_equal(resident(region, size - 1, size).value(), True)


def partial_shard(path: String, *, blocked: Bool) raises:
    # A cached header followed by scattered requests to both cached ends
    # and a cold middle. The first mapping must not suppress the next probe.
    comptime size = 32 << 20
    var block = List[Byte](length=1 << 20, fill=17)
    with open(path, "w") as f:
        f.write_all(block)
        _ = f.seek(size - len(block))
        f.write_all(block)
    var reader = BatchReader([path.copy()])
    if blocked:
        reader._io._fallback(Error("ring denied"))
    var header = [Sample(0, i * 8192, 4096) for i in range(4)]
    assert_equal(reader.read(header)[3][0], Byte(17))
    var file = OpenFile(path)
    var cold = not resident(file.fd(), size // 2).or_else(True)
    _ = file^
    var mixed = [
        Sample(0, 0, 4096),
        Sample(0, 8192, 4096),
        Sample(0, size // 2, 4096),
        Sample(0, size - 4096, 4096),
    ]
    var result = reader.read(mixed)
    assert_equal(result[2][0], Byte(0))
    assert_equal(result[3][0], Byte(17))
    if cold:
        assert_true(reader.method() != ReadMethod.mmap)
    if blocked:
        assert_true(not reader._io.queue)


def small_shuffle(path: String) raises:
    comptime width = 32 << 10
    comptime size = 64 * width
    var reader = BatchReader([path.copy()])
    var runs = [Sample(0, i * width, width) for i in range(8)]
    assert_true(not reader._io.policy._shuffle_hints(runs, width, size))
    for i in range(1, 8, 2):
        runs[i].offset -= width
        runs[i - 1].offset += width
    # Local swaps fit in the original sequential extent.
    assert_true(not reader._io.policy._shuffle_hints(runs, width, size))
    for second in [1, 37]:
        # A first adjacent pair can hide a shuffle. Leave the first
        # page unwritten so mincore can observe a real cold group.
        with open(path, "w") as f:
            _ = f.seek(size - 1)
            f.write("z")
        var group = [
            Sample(0, i * width, width)
            for i in [0, second, 60, 2, 45, 3, 32, 63]
        ]
        var fresh = BatchReader([path.copy()])
        var first = width
        if second != 1:
            assert_true(not fresh._io.policy._shuffle_hints(group, first, size))
            first -= 17
            group[0].count = first
        assert_true(fresh._io.policy._shuffle_hints(group, first, size))
        var file = OpenFile(path)
        var cold = not resident(file.fd(), 0).or_else(True)
        var batch = fresh.read(group)
        assert_equal(batch[0][0], Byte(0))
        assert_equal(batch[7][width - 1], Byte(122))
        if cold:
            assert_equal(fresh.method(), ReadMethod.pread)
            assert_true(fresh._io.policy.advise)
            assert_true(not fresh._io.policy.revisited(group, fresh.method()))
            assert_equal(fresh._io.policy.probe_in, 0)
        group[3].offset = Int.max
        assert_true(not fresh._io.policy._shuffle_hints(group, first, size))
        with assert_raises(contains="sample 3"):
            _ = fresh.read(group)


def sparse_subset(path: String, *, blocked: Bool) raises:
    # A hot page every MiB with holes in between. The second group adds
    # a request in a hole, away from either extreme and the middle sample.
    comptime step = 1 << 20
    comptime gap = 6 * step + step // 2
    var block = List[Byte](length=4096, fill=61)
    with open(path, "w") as f:
        for i in range(16):
            _ = f.seek(i * step)
            f.write_all(block)
    var file = OpenFile(path)
    var reader = BatchReader([path.copy()])
    if blocked:
        reader._io._fallback(Error("ring denied"))
    var group = [Sample(0, i * step, 4096) for i in range(16)]
    var size = file.size()
    var fd = file.fd()
    var page = Int(external_call["getpagesize", Int32]())
    var visible = cache_visible(fd, size, page)
    var cold = not resident(fd, gap).or_else(True)
    var shard = _Shard(fd, size)
    var cached = reader._io.policy._hot_subset(shard, group)
    var result = reader.read(group)
    for i in range(16):
        assert_equal(result[i][0], Byte(61))
    if visible and cached:
        assert_equal(reader.method(), ReadMethod.mmap)
    group[6] = Sample(0, Int.max, 4096)
    assert_true(not reader._io.policy._hot_subset(shard, group))
    group[6] = Sample(0, gap, 4096)
    if cold:
        assert_true(not reader._io.policy._hot_subset(shard, group))
    assert_equal(reader.read(group)[6][0], Byte(0))
    if cold:
        assert_true(reader.method() != ReadMethod.mmap)
    _ = file^


def sparse_scan(path: String) raises:
    # Both samples pass on a 4 KiB page system. A later hole must still
    # prevent eager preparation of the whole mapping.
    comptime size = (32 << 20) + 137
    var block = List[Byte](length=1 << 20, fill=17)
    with open(path, "w") as f:
        f.write_all(block)
        _ = f.seek(16 << 20)
        f.write_all(block)
        _ = f.seek(size - 1)
        f.write("z")
    var src = FileWindows(path)
    var missing = not resident(src._fd(), 24 << 20).or_else(True)
    guard case .some(first) = src.next_window() else:
        raise Error("Missing first window")
    assert_equal(first.bytes[0], Byte(17))
    if missing:
        assert_equal(len(first), 8 << 20)
    assert_equal(src.view_at(size - 1, 1)[0], Byte(122))


def quarantine(path: String) raises:
    with open(path, "w") as f:
        f.write("abc")
    var src = FileWindows(path, method=.uring)
    src._fallback = True
    ref queue = src._reads.value()
    _ = queue.start(src._file, 0, src._storage, 0, 3)
    with assert_raises(contains="injected"):
        _ = queue._wait_with_retry(broken)
    var dst = List[Byte](length=3, fill=0)
    with assert_raises(contains="Reopen"):
        src.read_into(0, dst)
    with assert_raises(contains="Reopen"):
        src.use_mapping()
    assert_equal(src._storage.count(), 2)


def quarantine_batch(path: String) raises:
    with open(path, "w") as f:
        f.write("abc")

    def close_reader(var reader: BatchReader):
        pass

    for cancel in [False, True]:
        var reader = BatchReader([path.copy()], method=.uring, depth=2)
        assert_equal(reader.read([Sample(0)])[0][1], Byte(98))
        # Model auto after selecting the queue. A lost wait must never
        # trigger a replay into a destination the kernel can still write.
        reader._io.policy.automatic = True
        reader._io.policy.probe_in = 1
        reader.submit([Sample(0, 2, 1), Sample(0, 0, 1)])
        var storage = reader._slots[1].storage.copy()
        guard case .some(ref queue) = reader._io.queue else:
            raise Error("Missing queue")
        with assert_raises(contains="injected"):
            _ = queue._wait_with_retry(broken)
        with assert_raises(contains="Reopen"):
            if cancel:
                reader.cancel()
            else:
                _ = reader.finish()
        with assert_raises(contains="Reopen"):
            reader.submit([Sample(0)])
        assert_equal(reader.method(), ReadMethod.uring)
        assert_equal(reader.stats().reads, 3)
        assert_equal(reader.current()[0][1], Byte(98))
        # This handle, the slot and the two independent loans. Only the
        # dependency's final drain can retire the loans now.
        assert_equal(storage.count(), 4)
        close_reader(reader^)
        assert_equal(storage.count(), 1)


def eviction_failure(path: String) raises:
    with open(path, "w") as f:
        f.write("abc")
    for automatic in [True, False]:
        for slots, depth in [(1, 2), (2, 1), (2, 2)]:
            var reader = BatchReader(
                [path.copy(), path.copy()],
                method=.uring,
                max_open=slots,
                depth=depth,
            )
            assert_equal(reader.read([Sample(0)])[0][0], Byte(97))
            # Inject a real kernel read failure on just the cached handle.
            # Reopening the original path still yields the right bytes.
            guard case .some(ref entry) = reader._io.files[0] else:
                raise Error("Missing file")
            entry.handle = .queued(OpenFile("."))
            reader._io.policy.automatic = automatic
            reader._io.policy.probe_in = 8
            var requests = [Sample(0, 1, 1), Sample(1, 2, 1)]
            var reason = String()
            if automatic:
                reader.submit(requests)
                assert_equal(reader.current()[0][0], Byte(97))
                var batch = reader.finish()
                assert_equal(batch[0][0], Byte(98))
                assert_equal(batch[1][0], Byte(99))
                assert_equal(reader.method(), ReadMethod.pread)
                guard case .some(var failure) = reader.fallback_reason() else:
                    raise Error("Missing fallback reason")
                reason = failure^
            else:
                try:
                    reader.submit(requests)
                    _ = reader.finish()
                except e:
                    reason = String(e)
                assert_equal(reader.current()[0][0], Byte(97))
                assert_equal(reader.method(), ReadMethod.uring)
            # The failure can surface at eviction, depth or finish. It
            # always belongs to file zero, never the incoming file.
            assert_true(reason.startswith("file 0: read at offset 1, length 1"))
            assert_equal(reader._slots[1].storage.count(), 1)
            assert_equal(reader.read([Sample(1)])[0][2], Byte(99))


def declined_lookahead(path: String) raises:
    with open(path, "w") as f:
        f.write("abc")
    var src = FileWindows(path, method=.uring, window_bytes=2)
    var foreground = src._start_read(0, 0)
    # Simulate the end of a huge file. The dependency refuses a range
    # whose end leaves no room for alignment, before submitting an SQE.
    src._size = Int.max
    with assert_raises():
        _ = src._start_read(Int.max - 1, src._stride)
    src._read_ahead(Int.max - 1)
    assert_equal(src._reads.value().pending(), 1)
    assert_equal(Bool(src._wait(foreground)), False)
    assert_equal(src._storage.count(), 1)
    src._size = 3
    assert_equal(src.view_at(2, 1)[0], Byte(99))


def main() raises:
    var tmp = TemporaryDirectory()
    try:
        partial_cache(String(t"{tmp.name}/sparse"))
        partial_shard(String(t"{tmp.name}/shard"), blocked=False)
        partial_shard(String(t"{tmp.name}/blocked"), blocked=True)
        small_shuffle(String(t"{tmp.name}/short"))
        sparse_subset(String(t"{tmp.name}/subset"), blocked=False)
        sparse_subset(String(t"{tmp.name}/subset-blocked"), blocked=True)
        sparse_scan(String(t"{tmp.name}/mixed"))
        quarantine(String(t"{tmp.name}/data"))
        quarantine_batch(String(t"{tmp.name}/batch"))
        eviction_failure(String(t"{tmp.name}/evict"))
        declined_lookahead(String(t"{tmp.name}/declined"))
    finally:
        tmp.__exit__()
    var file = OpenFile("/dev/zero")
    var storage = ArcPointer(Region(-1, 4096))
    var reads = Reads(direct=False, depth=1)
    with assert_raises():
        _ = reads.start(file, -1, storage, 0, 4096)
    assert_equal(reads.pending(), 0)
    assert_equal(storage.count(), 1)
    # A refused kernel read must return its loan and leave the queue usable.
    var directory = OpenFile(".")
    _ = reads.start(directory, 0, storage, 0, 4096)
    with assert_raises():
        _ = reads.wait().take()
    assert_equal(storage.count(), 1)
    _ = reads.start(file, 0, storage, 0, 4096)
    var calls = 0

    def interrupted(
        mut queue: ReadQueue[_Loan],
    ) raises {mut calls} -> Optional[Finished[_Loan]]:
        calls += 1
        if calls == 1:
            raise Error("transient wait failure")
        return queue.wait()

    _ = reads._wait_with_retry(interrupted).take()
    assert_equal(calls, 2)
    assert_equal(reads.pending(), 0)
    assert_equal(storage.count(), 1)
    _ = reads.start(file, 0, storage, 0, 4096)
    var scratch = List[Byte](length=1, fill=1)
    with assert_raises(contains="pending"):
        reads.read_now(file, 0, scratch)
    with assert_raises(contains="injected"):
        _ = reads._wait_with_retry(broken)
    assert_equal(reads.pending(), 1)
    assert_equal(storage.count(), 2)
    with assert_raises(contains="Reopen"):
        _ = reads.start(file, 0, storage, 0, 4096)
    _ = reads^
    assert_equal(storage.count(), 1)

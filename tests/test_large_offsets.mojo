"""Read a sparse shard across the signed and unsigned 32-bit boundaries."""

from std.sys import argv
from std.tempfile import TemporaryDirectory
from std.testing import assert_equal, assert_raises

from flywheel import BatchReader, FileWindows, ReadMethod, Sample

comptime _SIGNED = 1 << 31
comptime _UNSIGNED = 1 << 32
comptime _END = _UNSIGNED + 5


def check(data: ImmSpan[Byte, _], expected: StringSpan) raises:
    if data != expected.as_bytes():
        raise Error(t"Expected {expected.as_bytes()}, received {data}")


def windows(path: String, method: ReadMethod) raises:
    var src = FileWindows(
        path, method=method, window_bytes=64 << 10, lookahead=8
    )
    assert_equal(src.size(), _END)
    var dst = List[Byte](length=4, fill=0)
    src.read_into(_SIGNED - 2, dst)
    check(dst, "ijkl")
    check(src.view_at(_UNSIGNED - 3, 8), "ABCDEFGH")
    assert_equal(src.tell(), 0)
    src.seek(_UNSIGNED + 1)
    guard case .some(last) = src.next_window() else:
        raise Error("Missing final window")
    check(last.body(), "EFGH")
    assert_equal(src.tell(), _END)
    with assert_raises(contains="out of bounds"):
        _ = src.view_at(_END, 1)


def batches(path: String, other: String, method: ReadMethod) raises:
    var reader = BatchReader(
        [path.copy(), other.copy()],
        method=method,
        batch_bytes=32,
        max_open=1,
        depth=1,
    )
    var tail = [Sample(0, _UNSIGNED + 1, 4)]
    check(reader.read(tail).bytes, "EFGH")
    # Evict the descriptor while the previous batch is still readable.
    # The size cannot fit the reader's four-byte catalogue index.
    reader.submit([Sample(1)])
    check(reader.current().bytes, "EFGH")
    check(reader.finish().bytes, "!")
    var mixed = [
        Sample(0, _UNSIGNED - 4, 9),
        Sample(1, 0, 1),
        Sample(0, _SIGNED - 2, 4),
        Sample(0, 1, 4),
        Sample(0, _END, 0),
    ]
    var batch = reader.read(mixed)
    check(batch.bytes, "\x00ABCDEFGH!ijklbcde")
    for i in range(len(mixed)):
        assert_equal(batch.samples[i].offset, mixed[i].offset)
        assert_equal(len(batch[i]), mixed[i].count.or_else(-1))
    with assert_raises(contains="batch_bytes"):
        _ = reader.read([Sample(0)])
    with assert_raises(contains="file 0"):
        _ = reader.read([Sample(0, _END - 1, 2)])
    check(reader.read(tail).bytes, "EFGH")


def main() raises:
    var tmp = TemporaryDirectory()
    try:
        var path = String(t"{tmp.name}/sparse")
        var other = String(t"{tmp.name}/other")
        with open(path, "w") as f:
            # A truncated unsigned offset would find different bytes here.
            f.write("abcdefgh")
            _ = f.seek(_SIGNED - 2)
            f.write("ijkl")
            _ = f.seek(_UNSIGNED - 3)
            f.write("ABCDEFGH")
        with open(other, "w") as f:
            f.write("!")
        var modes: List[ReadMethod] = [.auto, .pread, .mmap]
        for arg in argv()[1:]:
            modes.append(ReadMethod.parse(arg))
        for mode in modes:
            windows(path, mode)
            batches(path, other, mode)
    finally:
        tmp.__exit__()

"""A broken completion wait must leave storage in the queue."""

from std.memory import ArcPointer
from std.testing import assert_equal, assert_raises

from flywheel._posix import Region
from flywheel._reads import OpenFile, Reads, _Loan
from io_uring import Finished, ReadQueue


def broken(mut queue: ReadQueue[_Loan]) raises -> Optional[Finished[_Loan]]:
    raise Error("injected wait failure")


def main() raises:
    var file = OpenFile("/dev/zero")
    var storage = ArcPointer(Region(-1, 4096))
    var reads = Reads(direct=False, depth=1)
    _ = reads.start(file, 0, storage, 0, 4096)
    with assert_raises(contains="injected"):
        _ = reads.wait[broken]()
    assert_equal(reads.pending(), 1)
    assert_equal(storage.count(), 2)
    with assert_raises(contains="Reopen"):
        _ = reads.start(file, 0, storage, 0, 4096)
    _ = reads^
    assert_equal(storage.count(), 1)

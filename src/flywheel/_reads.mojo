"""An open file, and background reads into memory that Flywheel owns.

Only this module imports io_uring, which exists only on Linux. Elsewhere the
package still has to parse, but nothing in it is instantiated.
"""

from std.io import FileHandle, RawFileDescriptor
from std.memory import ArcPointer
from std.os import abort
from std.sys.info import CompilationTarget
from io_uring import (
    DirectFile,
    FileRange,
    Finished,
    IoBuffer,
    ReadQueue,
    RequestId,
    SharedFile,
)
from ._posix import Region, file_size

comptime _LINUX = CompilationTarget.is_linux()


def direct_alignment(path: StringSpan) raises -> Int:
    """Ask the dependency how much a direct range could expand."""
    comptime if _LINUX:
        return DirectFile(path).offset_alignment()
    else:
        raise Error("O_DIRECT requires Linux")


struct OpenFile(Movable):
    """One descriptor for reads, mappings and flags."""

    # A queued read holds its own reference to a SharedFile.
    var _file: SharedFile if _LINUX else FileHandle

    def __init__(out self, path: StringSpan, *, direct: Bool = False) raises:
        comptime if _LINUX:
            if direct:
                self._file = SharedFile(DirectFile(path))
            else:
                self._file = SharedFile(FileHandle(path, "r"))
        else:
            if direct:
                raise Error("O_DIRECT requires Linux")
            self._file = FileHandle(path, "r")

    def fd(self) -> Int32:
        """Borrow the descriptor. It closes with this value."""
        comptime if _LINUX:
            return self._file.fd().unsafe_fd()
        else:
            return RawFileDescriptor(self._file)._raw()

    def size(self) raises -> Int:
        comptime if _LINUX:
            return file_size(self.fd())
        else:
            # Match the target's FileHandle.seek declaration of lseek.
            return Int(self._file.seek(0, 2))


struct _Loan(IoBuffer):
    """Memory lent to the queue until a read into it is done."""

    # A queue that cannot wait leaks its buffers, and this reference then
    # keeps the pages mapped. Memory of a caller has no owner here.
    var owner: Optional[ArcPointer[Region]]
    var address: Int
    var length: Int
    var file: Int

    def __init__(
        out self,
        dst: MutSpan[Byte, _],
        var owner: Optional[ArcPointer[Region]],
    ):
        self.owner = owner^
        self.address = Int(dst.unsafe_ptr())
        self.length = len(dst)
        self.file = -1

    def span[o: Origin, //](ref[o] self) -> Span[Byte, o]:
        # SAFETY: the owner, or the caller blocked in read_now, keeps these
        # bytes in place. Moving a loan moves only the address.
        return Span(
            unsafe_ptr=Pointer[Byte, o](unsafe_from_address=self.address),
            length=self.length,
        )


def _collect(mut queue: ReadQueue[_Loan]) raises -> Optional[Finished[_Loan]]:
    return queue.wait()


struct Reads(Movable):
    """An io_uring queue. Construction raises where io_uring is unavailable."""

    var _queue: ReadQueue[_Loan] if _LINUX else NoneType

    var _failed: Bool

    def __init__(out self, *, direct: Bool, depth: Optional[Int] = None) raises:
        self._failed = False
        comptime if _LINUX:
            # Pieces in flight, up to 1 MiB each or 512 KiB for direct reads.
            # Doubling either slowed cold 64 and 128 MiB windows on an NVMe
            # drive by 13 to 26%. Two 8 MiB windows never fill the queue.
            try:
                self._queue = ReadQueue[_Loan](
                    depth=depth.or_else(64 if direct else 32)
                )
            except e:
                raise Error(
                    t"io_uring is unavailable ({e}). Use method=.auto to allow"
                    t" pread"
                )
        else:
            raise Error("io_uring requires Linux")

    def start(
        mut self,
        file: OpenFile,
        offset: Int,
        storage: ArcPointer[Region],
        slot: Int,
        count: Int,
        *,
        submit: Bool = True,
        file_index: Int = -1,
    ) raises -> RequestId:
        """Start reading count bytes to position slot of storage.

        Do not read, write or lend out those bytes before wait returns the ID.
        """
        var dst = storage[].bytes()[slot : slot + count]
        var loan = _Loan(dst, storage.copy())
        loan.file = file_index
        return self._start(file, offset, loan^, submit=submit)

    def _start(
        mut self,
        file: OpenFile,
        offset: Int,
        var loan: _Loan,
        *,
        submit: Bool = True,
    ) raises -> RequestId:
        comptime if _LINUX:
            self.check()
            var id = self._queue.read(
                file._file, FileRange(offset, loan.length), loan^
            )
            if submit:
                self._queue.submit()
            return id
        else:
            raise Error("io_uring requires Linux")

    def submit(mut self):
        comptime if _LINUX:
            self._queue.submit()

    def check(self) raises:
        """A lost wait quarantines the queue and all of its destinations."""
        if self._failed:
            raise Error("Completion wait failed. Reopen the reader")

    def pending(self) -> Int:
        comptime if _LINUX:
            return self._queue.pending()
        else:
            return 0

    def wait[
        collect: def(mut ReadQueue[_Loan]) thin raises -> Optional[
            Finished[_Loan]
        ] = _collect
    ](mut self) raises -> Finished[_Loan]:
        """Hand back one loan, or quarantine the queue on terminal failure."""
        comptime if _LINUX:
            self.check()
            try:
                if case .some(var done) = collect(self._queue):
                    return done^
            except:
                # The dependency handles EINTR. Retry a failed wait once.
                try:
                    if case .some(var retry) = collect(self._queue):
                        return retry^
                except e:
                    # No more submissions to these pages. ReadQueue retains
                    # the file and region if even its final drain fails.
                    self._failed = True
                    raise Error(
                        t"Reopen after terminal completion failure: {e}"
                    )
            abort("no read is pending")
        else:
            abort("io_uring requires Linux")

    def read_now(
        mut self, file: OpenFile, offset: Int, dst: MutSpan[Byte, _]
    ) raises:
        """Fill dst before returning. Nothing else may be pending."""
        if self.pending():
            raise Error("Finish pending reads before lending caller storage")
        _ = self._start(file, offset, _Loan(dst, None))
        var done: Finished[_Loan]
        try:
            done = self.wait()
        except:
            # Unlike a region loan, this arbitrary caller span cannot be
            # quarantined. Returning would allow a concurrent kernel write.
            abort("Cannot confirm completion of a read into borrowed memory")
        _ = done^.take()

"""An open file, and background reads into memory that Flywheel owns.

Only this module imports io_uring, which exists only on Linux. Elsewhere the
package still has to parse, but nothing in it is instantiated.
"""

from std.ffi import external_call
from std.io import FileHandle, RawFileDescriptor
from std.memory import ArcPointer
from std.os import abort
from std.sys.info import CompilationTarget
from io_uring import (
    DirectFile,
    FileRange,
    IoBuffer,
    ReadQueue,
    RequestId,
    SharedFile,
)
from ._posix import Region

comptime _LINUX = CompilationTarget.is_linux()


struct OpenFile(Movable):
    """One descriptor for reads, mappings and flags."""

    # A queued read holds its own reference to a SharedFile.
    var _file: SharedFile if _LINUX else FileHandle

    def __init__(out self, path: StringSpan, *, direct: Bool = False) raises:
        comptime if _LINUX:
            if direct:
                self._file = SharedFile(DirectFile(String(path)))
            else:
                self._file = SharedFile(open(path, "r"))
        else:
            if direct:
                raise Error("O_DIRECT requires Linux")
            self._file = open(path, "r")

    def fd(self) -> Int32:
        """Borrow the descriptor. It closes with this value."""
        comptime if _LINUX:
            return self._file.fd().unsafe_fd()
        else:
            return RawFileDescriptor(self._file)._raw()

    def size(self) raises -> Int:
        comptime _SEEK_END = 2
        comptime if _LINUX:
            # The standard library declares lseek with a 64-bit whence here.
            # Match it, as two signatures for one C function do not compile.
            var size = external_call["lseek", Int](self.fd(), Int(0), _SEEK_END)
            if size < 0:
                raise Error("Cannot determine the file size")
            return size
        else:
            # Its declaration differs on macOS, so let it make the call.
            return Int(self._file.seek(0, _SEEK_END))


struct _Loan(IoBuffer):
    """Memory lent to the queue until a read into it is done."""

    # A queue that cannot wait leaks its buffers, and this reference then
    # keeps the pages mapped. Memory of a caller has no owner here.
    var owner: Optional[ArcPointer[Region]]
    var address: Int
    var length: Int

    def __init__(
        out self,
        dst: MutSpan[Byte, _],
        var owner: Optional[ArcPointer[Region]],
    ):
        self.owner = owner^
        self.address = Int(dst.unsafe_ptr())
        self.length = len(dst)

    def span[o: Origin, //](ref[o] self) -> Span[Byte, o]:
        # SAFETY: the owner, or the caller blocked in read_now, keeps these
        # bytes in place. Moving a loan moves only the address.
        return Span(
            unsafe_ptr=Pointer[Byte, o](unsafe_from_address=self.address),
            length=self.length,
        )


@fieldwise_init
struct Completed(Movable):
    var id: RequestId
    var error: Optional[Error]


struct Reads(Movable):
    """An io_uring queue. Construction raises where io_uring is unavailable."""

    var _queue: ReadQueue[_Loan] if _LINUX else NoneType

    def __init__(out self, *, direct: Bool) raises:
        comptime if _LINUX:
            # Pieces in flight, up to 1 MiB each or 512 KiB for direct reads.
            # Doubling either slowed cold 64 and 128 MiB windows on an NVMe
            # drive by 13 to 26%. Two 8 MiB windows never fill the queue.
            try:
                self._queue = ReadQueue[_Loan](depth=64 if direct else 32)
            except:
                raise Error(
                    "io_uring is unavailable. Use method=.auto to allow pread"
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
    ) raises -> RequestId:
        """Start reading count bytes to position slot of storage.

        Do not read, write or lend out those bytes before wait returns the ID.
        """
        var dst = storage[].bytes()[slot : slot + count]
        return self._start(file, offset, _Loan(dst, storage.copy()), count)

    def _start(
        mut self, file: OpenFile, offset: Int, var loan: _Loan, count: Int
    ) raises -> RequestId:
        comptime if _LINUX:
            var id = self._queue.read(
                file._file, FileRange(offset, count), loan^
            )
            self._queue.submit()
            return id
        else:
            raise Error("io_uring requires Linux")

    def wait(mut self) -> Completed:
        """Return any finished read. At least one must be pending."""
        comptime if _LINUX:
            while True:
                try:
                    if case .some(var done) = self._queue.wait():
                        return Completed(done.id, done.error.copy())
                    abort("no read is pending")
                except:
                    # Waiting failed, so the kernel may still write to memory
                    # that our caller is about to reuse. Do not return early.
                    pass
        else:
            abort("io_uring requires Linux")

    def read_now(
        mut self, file: OpenFile, offset: Int, dst: MutSpan[Byte, _]
    ) raises:
        """Fill dst before returning. Nothing else may be pending."""
        _ = self._start(file, offset, _Loan(dst, None), len(dst))
        var done = self.wait()
        if case .some(ref error) = done.error:
            raise error.copy()

"""POSIX regions and cursor-independent reads."""

from std.ffi import ErrNo, external_call, get_errno
from std.sys.info import CompilationTarget


struct Region(Movable):
    var address: Int
    var length: Int

    def __init__(
        out self,
        fd: Int32,
        size: Int,
        offset: Int = 0,
        *,
        shared: Bool = False,
        writable: Bool = False,
    ) raises:
        # File mappings are private. Ring mappings are shared
        # with the kernel. Anonymous pages are aligned for direct disk reads
        # and for registration with a device.
        var flags: Int32 = 1 if shared else 2
        if fd == -1:
            flags |= Int32(0x20 if CompilationTarget.is_linux() else 0x1000)
        var prot: Int32 = 3 if shared or writable or fd == -1 else 1
        if size == 0:
            self.address = 0
            self.length = 0
            return
        var p = external_call["mmap", Int](
            Int(0), size, prot, flags, fd, offset
        )
        if p == -1:
            raise Error(String("mmap failed: ", get_errno()))
        self.address = p
        self.length = size

    def __deinit__(deinit self):
        if self.length:
            _ = external_call["munmap", Int32](self.address, self.length)


def pread_all(
    fd: Int32, address: Int, position: Int, count: Int, padded: Int
) -> Int:
    """Return errno or zero. Only direct I/O may request padding after EOF."""
    var done = 0
    while done < count:
        var n = external_call["pread", Int](
            fd, address + done, min(1 << 30, padded - done), position + done
        )
        if n < 0:
            var err = get_errno()
            if err == ErrNo.EINTR:
                continue
            return Int(err.value)
        if n == 0:
            return Int(ErrNo.EIO.value)
        done += n
    return 0

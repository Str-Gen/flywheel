"""POSIX regions and cursor-independent reads."""

from std.ffi import ErrNo, external_call, get_errno
from std.sys.info import CompilationTarget


struct Region(Movable):
    """An owned mapping. Pages mapped from a file are read-only by default."""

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

    def bytes(ref self) -> Span[Byte, origin_of(self)]:
        """Borrow the whole mapping. Writing needs writable pages."""
        if not self.length:
            return {}
        # SAFETY: mmap returned length bytes at address, and only the
        # destructor unmaps them.
        return Span(
            unsafe_ptr=Pointer[Byte, origin_of(self)](
                unsafe_from_address=self.address
            ),
            length=self.length,
        )

    def unsafe_at[
        T: AnyType
    ](self, offset: Int) -> MutPointer[T, MutUntrackedOrigin]:
        """Point at a T that the kernel shares through this mapping.

        SAFETY: the caller keeps the region alive and the offset in bounds.
        """
        return {unsafe_from_address = self.address + offset}

    def __deinit__(deinit self):
        if self.length:
            _ = external_call["munmap", Int32](self.address, self.length)


def pread_all(
    fd: Int32, dst: MutSpan[Byte, _], position: Int, count: Int
) -> Int:
    """Fill at least the first count bytes of dst. Return errno or zero.

    Only direct I/O may pass a dst longer than count, as padding after EOF.
    """
    var done = 0
    while done < count:
        var rest = dst[done:]
        var n = external_call["pread", Int](
            fd, rest.unsafe_ptr(), min(1 << 30, len(rest)), position + done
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

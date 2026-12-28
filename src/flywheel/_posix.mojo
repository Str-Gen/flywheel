"""POSIX regions and cursor-independent reads."""

from std.ffi import ErrNo, external_call, get_errno
from std.sys.info import CompilationTarget


# Offsets, lengths and addresses of direct reads are multiples of this.
comptime DIRECT_ALIGN = 4096
# Bound a single read request, and so the window and lookahead sizes.
comptime MAX_READ_BYTES = 1 << 30

comptime _PROT_READ = Int32(1)
comptime _PROT_WRITE = Int32(2)
comptime _MAP_PRIVATE = Int32(2)
comptime _MAP_ANONYMOUS = Int32(
    0x20 if CompilationTarget.is_linux() else 0x1000
)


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
        writable: Bool = False,
    ) raises:
        # Mappings are private. Anonymous pages are aligned for direct disk
        # reads and for registration with a device.
        var flags = _MAP_PRIVATE
        if fd == -1:
            flags |= _MAP_ANONYMOUS
        var prot = _PROT_READ
        if writable or fd == -1:
            prot |= _PROT_WRITE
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
            fd,
            rest.unsafe_ptr(),
            min(MAX_READ_BYTES, len(rest)),
            position + done,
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


def resident(fd: Int32, offset: Int) -> Optional[Bool]:
    """Sample one requested page without faulting it in. Advisory only."""
    comptime if CompilationTarget.is_linux():
        var page = Int(external_call["getpagesize", Int32]())
        if page <= 0:
            return None
        try:
            var probe = Region(fd, page, offset - offset % page)
            var state: Byte = 0
            # mincore writes one byte per page in the supplied mapping.
            var rc = external_call["mincore", Int32](
                probe.address, page, Pointer(to=state)
            )
            _ = probe^
            if not rc:
                return Bool(state & 1)
        except:
            pass
    return None

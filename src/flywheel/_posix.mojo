"""POSIX regions and cursor-independent reads."""

from std.ffi import ErrNo, external_call, get_errno
from std.io import FileDescriptor, RawFileDescriptor
from std.io.file import O_CLOEXEC, O_RDONLY
from std.math import align_up, ceildiv
from std.os import SEEK_END
from std.sys.info import CompilationTarget
from io_uring.mojix.mm import Advice, madvise


# Offsets, lengths and addresses of direct reads are multiples of this.
comptime DIRECT_ALIGN = 4096
# Bound a single read request, and so the window and lookahead sizes.
comptime MAX_READ_BYTES = 1 << 30
comptime RESIDENCY_PAGES = 256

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

    def prefer_large_pages(mut self):
        """Reduce first-touch cost for slots we will fill or register."""
        if self.length >= 2 << 20:
            self._advise(Advice.HUGEPAGE)

    def avoid_readahead(mut self):
        """Limit unexpected disk reads on faults in a sparse access pattern."""
        self._advise(Advice.RANDOM)

    def _advise(mut self, advice: Advice):
        comptime if CompilationTarget.is_linux():
            # SAFETY: the live region owns the full page-aligned mapping.
            # These hints borrow its address only for the system call.
            try:
                madvise(
                    unsafe_ptr=self.bytes().unsafe_ptr(),
                    len=UInt(self.length),
                    advice=advice,
                )
            except:
                # The mapping remains usable if the kernel refuses a hint.
                pass

    def __deinit__(deinit self):
        if self.length:
            _ = external_call["munmap", Int32](self.address, self.length)


struct CachedFile(Movable):
    """Reuse the catalogue's path storage across synchronous opens."""

    var descriptor: FileDescriptor

    def __init__(out self, mut path: String) raises:
        # FileHandle converts a path to an owned String on every open. Here
        # the caller already owns it, including the space for a terminator.
        var fd = external_call["open", Int32, num_fixed_args=2](
            path.as_c_string_span(), Int32(O_RDONLY | O_CLOEXEC)
        )
        if fd < 0:
            raise Error(t"open failed: {get_errno()}")
        # SAFETY: this new descriptor is exclusively owned by the result.
        self.descriptor = FileDescriptor(
            unsafe_raw_fd=RawFileDescriptor(unsafe_unchecked_value=fd)
        )

    def fd(self) -> Int32:
        return self.descriptor._raw()

    def size(self) raises -> Int:
        return file_size(self.fd())

    def __deinit__(deinit self):
        try:
            self.descriptor^.close()
        except:
            pass


def file_size(fd: Int32) raises -> Int:
    """Seek to EOF on a handle used only for positioned I/O."""
    # SAFETY: fd is borrowed from an open file. Match FileHandle.seek's
    # declaration of lseek, including the nominal descriptor type on arm64.
    var raw = RawFileDescriptor(unsafe_unchecked_value=fd)
    var size = external_call["lseek", Int64](raw, Int64(0), Int(SEEK_END))
    if size < 0:
        raise Error(t"lseek failed: {get_errno()}")
    return Int(size)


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


def hint_pages(fd: Int32, offset: Int, count: Int) -> Bool:
    """Request page-cache read-ahead for a nonempty interval in this file."""
    comptime if CompilationTarget.is_linux():
        # A zero length would request the rest of the file, through EOF.
        if count <= 0:
            return False
        comptime POSIX_FADV_WILLNEED = Int32(3)
        return not external_call["posix_fadvise", Int32](
            fd, offset, count, POSIX_FADV_WILLNEED
        )
    else:
        return False


def _resident[
    limit: Int
](address: Int, length: Int, page: Int) -> Optional[Bool]:
    # Callers supply a live, page-aligned mapping. mincore writes
    # one byte per page, including a partial last page.
    var count = ceildiv(length, page)
    if count > limit:
        return None
    var state = Array[Byte, limit](fill=0)
    if external_call["mincore", Int32](address, length, Pointer(to=state)):
        return None
    for i in range(count):
        if not Bool(state[i] & 1):
            return False
    return True


def _sample(offset: Int, end: Int, page: Int) -> Tuple[Int, Int]:
    var start = offset - offset % page
    var length = 1 if end <= offset else min(
        RESIDENCY_PAGES * page, end - start
    )
    return start, length


def resident(region: Region, offset: Int, end: Int = 0) -> Optional[Bool]:
    """Sample an existing mapping without creating another one."""
    comptime if CompilationTarget.is_linux():
        var page = Int(external_call["getpagesize", Int32]())
        if page > 0 and 0 <= offset < region.length and end <= region.length:
            var start, length = _sample(offset, end, page)
            return _resident[RESIDENCY_PAGES](
                region.address + start, length, page
            )
    return None


def resident(fd: Int32, offset: Int, end: Int = 0) -> Optional[Bool]:
    """Check up to 256 pages for residency without faulting them in."""
    comptime if CompilationTarget.is_linux():
        var page = Int(external_call["getpagesize", Int32]())
        if page <= 0:
            return None
        var start, length = _sample(offset, end, page)
        try:
            var probe = Region(fd, length, start)
            var result = _resident[RESIDENCY_PAGES](
                probe.address, probe.length, page
            )
            _ = probe^
            return result
        except:
            pass
    return None


def cache_visible(fd: Int32, size: Int, page: Int) -> Bool:
    """Check that Linux reports cache misses for this bounded mapping."""
    # Linux can hide cache state by reporting every page as resident.
    # Query the first page beyond EOF without ever dereferencing it.
    return (
        page > 0
        and 0 < size <= MAX_READ_BYTES
        and not resident(fd, align_up(size, page)).or_else(True)
    )


def prepare_cached(data: MutSpan[Byte, _], *, var populate: Bool) -> Bool:
    """Check all pages and optionally install read-only page table entries."""
    var page = Int(external_call["getpagesize", Int32]())
    if page <= 0:
        return False
    comptime pages = 4096
    var width = page * pages
    for start in range(0, len(data), width):
        var part = data[start : min(start + width, len(data))]
        var p = part.unsafe_ptr()
        if not _resident[pages](Int(p), len(part), page).or_else(False):
            return False
        if not populate:
            continue
        try:
            # SAFETY: part is page-aligned and mapped through the call.
            # POPULATE_READ needs only read permission and keeps no pointer.
            madvise(
                unsafe_ptr=p, len=UInt(len(part)), advice=Advice.POPULATE_READ
            )
        except:
            # A kernel without POPULATE_READ can still map hot pages.
            populate = False
    return True

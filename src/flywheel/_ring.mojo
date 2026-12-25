"""One submitter, one bounded batch in flight, no polling thread.

Adapted from the exact-read and partial submission handling in
Str-Gen/io_uring (io_uring/positioned.mojo, eb1c7d7). Use libc syscall
on both Linux architectures and read into a reusable caller-owned range.
The layouts below are the 64-bit Linux io_uring UAPI, without SQE128 or
CQE32. We use only IORING_OP_READ (Linux 5.6+).
"""

from std.atomic import Atomic
from std.ffi import ErrNo, external_call, get_errno
from std.sys import size_of
from std.sys.info import CompilationTarget
from ._posix import Region, pread_all

comptime _DEPTH = 32
comptime _Word = MutPointer[UInt32, MutUntrackedOrigin]


@fieldwise_init
struct _Entry(TrivialRegisterPassable):
    var op_flags_prio: UInt32
    var fd: Int32
    var offset: Int
    var address: Int
    var length: UInt32
    var rw_flags: UInt32
    var tag: Int
    var padding0: UInt64
    var padding1: UInt64
    var padding2: UInt64


@fieldwise_init
struct _Result(TrivialRegisterPassable):
    var tag: Int
    var result: Int32
    var flags: UInt32


@fieldwise_init
struct _Descriptor(Movable):
    var fd: Int32

    def __deinit__(deinit self):
        _ = external_call["close", Int32](self.fd)


def _syscall(nr: Int, a: Int, b: Int, c: Int = 0, d: Int = 0) -> Int:
    comptime if CompilationTarget.is_linux():
        var result = external_call["syscall", Int](
            nr, a, b, c, d, Int(0), Int(0)
        )
        return result if result >= 0 else -Int(get_errno().value)
    else:
        return -Int(ErrNo.ENOSYS.value)


def _enter(fd: Int32, count: Int) -> Int:
    return _syscall(426, Int(fd), count)


struct Ring(Movable):
    var _fd: _Descriptor
    var _queues: Region
    var _entries: Region
    var _sq_head: _Word
    var _sq_tail: _Word
    var _cq_head: _Word
    var _cq_tail: _Word
    var _results: MutPointer[_Result, MutUntrackedOrigin]
    var _mask: UInt32
    var _tail: UInt32
    var _head: UInt32
    var _pending: Int
    var _error: Int

    def __init__(out self) raises:
        comptime assert size_of[_Entry]() == 64 and size_of[_Result]() == 16
        # io_uring_params has ten u32 words followed by the SQ and CQ
        # offsets (ten words each). Reserve an eight-byte aligned block.
        var params = Array[UInt64, 15](fill=0)
        var rc = _syscall(425, _DEPTH, Int(Pointer(to=params)))
        if rc < 0:
            raise Error(String("io_uring_setup failed, errno ", -rc))
        var fd = _Descriptor(Int32(rc))
        ref p = Pointer(to=params).unsafe_bitcast[Array[UInt32, 30]]()[]
        # SINGLE_MMAP has been available since 5.4. No SQPOLL, so the
        # kernel cannot consume a published entry until we call enter.
        if not (p[5] & 1) or p[0] != _DEPTH or p[1] < _DEPTH:
            raise Error("Unsupported io_uring layout")
        var bytes = max(Int(p[16]) + 4 * _DEPTH, Int(p[25]) + 16 * Int(p[1]))
        var q = Region(fd.fd, bytes, shared=True)
        var e = Region(fd.fd, 64 * _DEPTH, 0x10000000, shared=True)
        var slots = _Word(unsafe_from_address=q.address + Int(p[16]))
        for i in range(_DEPTH):
            slots.unsafe_offset(i)[] = UInt32(i)
        self._sq_head = _Word(unsafe_from_address=q.address + Int(p[10]))
        self._sq_tail = _Word(unsafe_from_address=q.address + Int(p[11]))
        self._cq_head = _Word(unsafe_from_address=q.address + Int(p[20]))
        self._cq_tail = _Word(unsafe_from_address=q.address + Int(p[21]))
        self._results = type_of(self._results)(
            unsafe_from_address=q.address + Int(p[25])
        )
        self._mask = p[1] - 1
        self._tail = 0
        self._head = 0
        self._pending = 0
        self._error = 0
        self._entries = e^
        self._queues = q^
        self._fd = fd^

    def submit[
        enter: def(Int32, Int) thin -> Int = _enter
    ](
        mut self,
        fd: Int32,
        dst: MutSpan[Byte, _],
        offset: Int,
        count: Int,
        *,
        background: Bool = False,
    ):
        """Start reading count bytes into dst, which may be longer to pad EOF.

        The kernel writes to dst after this returns, which its origin cannot
        express. The owner must call finish before it releases, resizes or
        exposes dst.
        """
        debug_assert(self._pending == 0)
        var padded = len(dst)
        # SAFETY: submission entries hold plain addresses. Each one covers a
        # disjoint chunk of dst. The tag gives the required length, excluding
        # alignment padding after EOF.
        var address = Int(dst.unsafe_ptr())
        var entries = MutPointer[_Entry, MutUntrackedOrigin](
            unsafe_from_address=self._entries.address
        )
        var chunk = max(
            1 << 20, ((padded + _DEPTH - 1) // _DEPTH + 4095) & ~4095
        )
        var n = 0
        for start in range(0, count, chunk):
            var slot = Int(self._tail & (_DEPTH - 1))
            var length = min(chunk, padded - start)
            entries.unsafe_offset(slot)[] = _Entry(
                # IOSQE_ASYNC prevents a hot page-cache hit from making
                # enter() do the next window's entire copy synchronously.
                22 | (UInt32(background) << 12),
                fd,
                offset + start,
                address + start,
                UInt32(length),
                0,
                (slot << 32) | min(count - start, length),
                0,
                0,
                0,
            )
            self._tail += 1
            n += 1

        Atomic[UInt32].store[ordering=.release](self._sq_tail, self._tail)
        var remaining = n
        while remaining:
            var requested = remaining
            var rc = enter(self._fd.fd, requested)
            var head = Atomic[UInt32].load[ordering=.acquire](self._sq_head)
            remaining = Int(self._tail - head)
            if rc == 0 and remaining == requested:
                # No SQPOLL thread can advance this queue independently.
                # Do not retry the same suffix forever.
                rc = -Int(ErrNo.EIO.value)
            if rc < 0 and rc != -Int(ErrNo.EINTR.value):
                # Retract only unconsumed submissions. The consumed prefix
                # must still be drained before the memory can be reused.
                self._tail = head
                Atomic[UInt32].store[ordering=.release](self._sq_tail, head)
                self._error = -rc
                break
        self._pending = n - remaining

    def finish(mut self) -> Int:
        while self._pending:
            var tail = Atomic[UInt32].load[ordering=.acquire](self._cq_tail)
            if tail == self._head:
                # IORING_ENTER_GETEVENTS, minimum one completion.
                var rc = _syscall(426, Int(self._fd.fd), 0, 1, 1)
                if rc < 0 and rc != -Int(ErrNo.EINTR.value):
                    self._error = -rc
                continue
            while self._head != tail:
                var c = self._results.unsafe_offset(
                    Int(self._head & self._mask)
                )[]
                var wanted = c.tag & 0xFFFFFFFF
                if Int(c.result) < wanted and not self._error:
                    if c.result < 0 and c.result != -ErrNo.EINTR.value:
                        self._error = -Int(c.result)
                    else:
                        # Keep the queue drained and resume just this range.
                        var e = ImmPointer[_Entry, ImmUntrackedOrigin](
                            unsafe_from_address=self._entries.address
                        ).unsafe_offset(c.tag >> 32)[]
                        var n = max(0, Int(c.result))
                        # SAFETY: this entry's chunk of dst, which the owner
                        # keeps alive until the batch is finished.
                        var chunk = MutSpan[Byte, MutUntrackedOrigin](
                            unsafe_ptr=MutPointer[Byte, MutUntrackedOrigin](
                                unsafe_from_address=e.address
                            ),
                            length=Int(e.length),
                        )
                        self._error = pread_all(
                            e.fd, chunk[n:], e.offset + n, wanted - n
                        )
                self._head += 1
                self._pending -= 1
            Atomic[UInt32].store[ordering=.release](self._cq_head, self._head)
        var error = self._error
        self._error = 0
        return error

    def __deinit__(deinit self):
        _ = self.finish()

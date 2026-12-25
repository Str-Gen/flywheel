"""One submitter, one bounded batch in flight, no polling thread.

Adapted from the exact-read and partial submission handling in
Str-Gen/io_uring (io_uring/positioned.mojo, eb1c7d7). Use libc syscall
on both Linux architectures and read into a reusable caller-owned range.
The layouts below are the 64-bit Linux io_uring UAPI, without SQE128 or
CQE32. We use only IORING_OP_READ (Linux 5.6+).
"""

from std.atomic import Atomic
from std.math import align_up, ceildiv
from std.ffi import ErrNo, external_call, get_errno
from std.sys import size_of
from std.sys.info import CompilationTarget
from ._posix import CHUNK_BYTES, DIRECT_ALIGN, Region, pread_all

comptime _DEPTH = 32
comptime _Word = MutPointer[UInt32, MutUntrackedOrigin]

# System call numbers, the same on x86-64 and arm64.
comptime _SYS_IO_URING_SETUP = 425
comptime _SYS_IO_URING_ENTER = 426
comptime _ENTER_GETEVENTS = 1
comptime _FEAT_SINGLE_MMAP = UInt32(1)
comptime _OFF_SQES = 0x10000000
comptime _OP_READ = UInt32(22)
# IOSQE_ASYNC, a bit in the flags byte that follows the opcode byte and is
# packed with it into op_flags_prio.
comptime _SQE_ASYNC = UInt32(1 << 4) << 8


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
struct _SubmissionOffsets(Defaultable, TrivialRegisterPassable):
    """Mirror io_sqring_offsets."""

    var head: UInt32
    var tail: UInt32
    var ring_mask: UInt32
    var ring_entries: UInt32
    var flags: UInt32
    var dropped: UInt32
    var array: UInt32
    var reserved: UInt32
    var user_address: UInt64


@fieldwise_init
struct _CompletionOffsets(Defaultable, TrivialRegisterPassable):
    """Mirror io_cqring_offsets."""

    var head: UInt32
    var tail: UInt32
    var ring_mask: UInt32
    var ring_entries: UInt32
    var overflow: UInt32
    var entries: UInt32
    var flags: UInt32
    var reserved: UInt32
    var user_address: UInt64


@fieldwise_init
struct _Params(Defaultable, TrivialRegisterPassable):
    """Mirror io_uring_params, which setup reads and fills in."""

    var sq_entries: UInt32
    var cq_entries: UInt32
    var flags: UInt32
    var sq_thread_cpu: UInt32
    var sq_thread_idle: UInt32
    var features: UInt32
    var wq_fd: UInt32
    var reserved0: UInt32
    var reserved1: UInt32
    var reserved2: UInt32
    var sq: _SubmissionOffsets
    var cq: _CompletionOffsets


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
    return _syscall(_SYS_IO_URING_ENTER, Int(fd), count)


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
        comptime assert size_of[_Params]() == 120
        comptime if not CompilationTarget.is_linux():
            raise Error("io_uring requires Linux")
        var params = _Params()
        var rc = _syscall(_SYS_IO_URING_SETUP, _DEPTH, Int(Pointer(to=params)))
        if rc < 0:
            raise Error(String("io_uring_setup failed, errno ", -rc))
        var fd = _Descriptor(Int32(rc))
        # SINGLE_MMAP has been available since 5.4. No SQPOLL, so the
        # kernel cannot consume a published entry until we call enter.
        if (
            not (params.features & _FEAT_SINGLE_MMAP)
            or params.sq_entries != _DEPTH
            or params.cq_entries < _DEPTH
        ):
            raise Error("Unsupported io_uring layout")
        var sq_array = Int(params.sq.array)
        var cq_entries = Int(params.cq.entries)
        var bytes = max(
            sq_array + size_of[UInt32]() * _DEPTH,
            cq_entries + size_of[_Result]() * Int(params.cq_entries),
        )
        var q = Region(fd.fd, bytes, shared=True)
        var e = Region(
            fd.fd, size_of[_Entry]() * _DEPTH, _OFF_SQES, shared=True
        )
        var slots = q.unsafe_at[UInt32](sq_array)
        for i in range(_DEPTH):
            slots.unsafe_offset(i)[] = UInt32(i)
        self._sq_head = q.unsafe_at[UInt32](Int(params.sq.head))
        self._sq_tail = q.unsafe_at[UInt32](Int(params.sq.tail))
        self._cq_head = q.unsafe_at[UInt32](Int(params.cq.head))
        self._cq_tail = q.unsafe_at[UInt32](Int(params.cq.tail))
        self._results = q.unsafe_at[_Result](cq_entries)
        self._mask = params.cq_entries - 1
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
        var entries = self._entries.unsafe_at[_Entry](0)
        var chunk = max(
            CHUNK_BYTES, align_up(ceildiv(padded, _DEPTH), DIRECT_ALIGN)
        )
        var n = 0
        for start in range(0, count, chunk):
            var slot = Int(self._tail & (_DEPTH - 1))
            var length = min(chunk, padded - start)
            entries.unsafe_offset(slot)[] = _Entry(
                # IOSQE_ASYNC prevents a hot page-cache hit from making
                # enter() do the next window's entire copy synchronously.
                _OP_READ | (_SQE_ASYNC if background else 0),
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
                # Submit nothing and wait for at least one completion.
                var rc = _syscall(
                    _SYS_IO_URING_ENTER,
                    Int(self._fd.fd),
                    0,
                    1,
                    _ENTER_GETEVENTS,
                )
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
                        var e = self._entries.unsafe_at[_Entry](
                            size_of[_Entry]() * (c.tag >> 32)
                        )[]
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

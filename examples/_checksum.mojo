"""Sum every input byte modulo 2**32 for the CPU benchmark consumers."""

from std.algorithm.functional import vectorize
from std.sys import simd_width_of


def checksum(data: ImmSpan[Byte, _]) -> UInt32:
    comptime width = simd_width_of[DType.uint32]()
    var acc = SIMD[.uint32, width](0)

    def add[n: Int](i: Int) {mut acc, imm data}:
        comptime if n == width:
            # SAFETY: vectorize covers full vectors within the span.
            acc += (
                data.unsafe_ptr()
                .unsafe_load[width=width, alignment=1](i)
                .cast[.uint32]()
            )
        else:
            acc[0] += UInt32(data[i])

    vectorize[width, unroll_factor=4](len(data), add)
    return acc.reduce_add()

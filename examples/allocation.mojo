"""First host allocation, explicit transfers and correctness in a fresh process."""

from max.gpu.host import DeviceContext, DeviceBuffer
from std.sys import argv
from std.time import perf_counter
from std.testing import assert_equal
from flywheel import HostWindow


def exercise(
    ctx: DeviceContext[],
    gpu: DeviceBuffer[.uint32],
    var data: MutSpan[UInt32, _],
    copies: Int,
    setup: Float64,
    registered: Bool,
) raises:
    for i in range(len(data)):
        data[i] = UInt32(i) ^ 0x7ACE
    # Borrow the same host range for all the copies. Drain on failure
    # before the owner can release its pages.
    try:
        ctx.enqueue_copy(gpu, data.unsafe_ptr())
        ctx.synchronize()
        for i in range(len(data)):
            data[i] = 0
        ctx.enqueue_copy(data.unsafe_ptr(), gpu)
        ctx.synchronize()
        for i in range(len(data)):
            assert_equal(data[i], UInt32(i) ^ 0x7ACE)
        var start = perf_counter()
        for _ in range(copies):
            ctx.enqueue_copy(gpu, data.unsafe_ptr())
        ctx.synchronize()
        var middle = perf_counter()
        for _ in range(copies):
            ctx.enqueue_copy(data.unsafe_ptr(), gpu)
        ctx.synchronize()
        var end = perf_counter()
        for i in range(len(data)):
            assert_equal(data[i], UInt32(i) ^ 0x7ACE)
        print(Int(registered), setup, middle - start, end - middle)
    finally:
        ctx.synchronize()


def main() raises:
    var args = argv()
    if len(args) != 4:
        raise Error(
            "Usage: allocation registered|runtime|pageable WORDS COPIES"
        )
    var method = args[1]
    var n = Int(args[2])
    var copies = Int(args[3])
    if n < 1 or n > Int(UInt32.max) or copies <= 0:
        raise Error("Need a positive UInt32 word count and positive copies")
    var ctx = DeviceContext()
    var gpu = ctx.enqueue_create_buffer[.uint32](n)
    gpu.enqueue_fill(0)
    ctx.synchronize()
    var start = perf_counter()
    if method == "registered":
        var window = HostWindow[.uint32](ctx, n)
        ctx.synchronize()
        var seconds = perf_counter() - start
        var registered = window.registered()
        exercise(ctx, gpu, window.span(), copies, seconds, registered)
    elif method == "runtime":
        var host = ctx.enqueue_create_host_buffer[.uint32](n)
        ctx.synchronize()
        var seconds = perf_counter() - start
        var view = Span(unsafe_ptr=host.unsafe_ptr(), length=n)
        try:
            exercise(ctx, gpu, view, copies, seconds, False)
        finally:
            _ = host^
    elif method == "pageable":
        var host = List[UInt32](unsafe_uninit_length=n)
        exercise(ctx, gpu, host[:], copies, perf_counter() - start, False)
    else:
        raise Error("Unknown host allocation policy")

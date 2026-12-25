"""Read every byte on the selected processor and sum modulo 2**32."""

from std.atomic import Atomic
from std.math import ceildiv
from max.gpu.host.info import try_default_accelerator_succeeds
from std.sys import argv, simd_width_of
from std.time import perf_counter
from max.gpu import WARP_SIZE, global_idx, thread_idx
from max.gpu.primitives import block
from max.gpu.host import DeviceContext, DeviceBuffer
from flywheel import FileWindows, DeviceConsumer, ReadMethod

comptime _THREADS = WARP_SIZE * 4
comptime _LOAD = 16


def checksum_kernel(
    src: ImmPointer[UInt8, ImmUntrackedOrigin],
    size: UInt32,
    dst: MutPointer[UInt32, MutUntrackedOrigin],
):
    var i = global_idx.x * _LOAD
    var acc: UInt32 = 0
    if i + _LOAD <= Int(size):
        acc = (
            src.unsafe_load[width=_LOAD, alignment=1](i)
            .cast[.uint32]()
            .reduce_add()
        )
    else:
        for j in range(i, Int(size)):
            acc += UInt32(src.unsafe_offset(j)[])
    var total = block.sum[block_size=_THREADS, broadcast=False](acc)
    if thread_idx.x == 0:
        _ = Atomic[UInt32].fetch_add(dst, total)


struct Checksum(DeviceConsumer):
    var result: DeviceBuffer[DType.uint32]

    def __init__(out self, ctx: DeviceContext[]) raises:
        self.result = ctx.enqueue_create_buffer[.uint32](1)
        self.result.enqueue_fill(0)

    def consume(
        mut self,
        ctx: DeviceContext[],
        offset: Int,
        data: DeviceBuffer[DType.uint8],
    ) raises:
        ctx.enqueue_function[checksum_kernel](
            data,
            UInt32(len(data)),
            self.result,
            grid_dim=ceildiv(len(data), _THREADS * _LOAD),
            block_dim=_THREADS,
        )

    def read(self, ctx: DeviceContext[]) raises -> UInt32:
        var value: UInt32 = 0
        ctx.enqueue_copy(Pointer(to=value), self.result)
        ctx.synchronize()
        return value


def cpu(mut src: FileWindows) raises -> UInt32:
    comptime width = simd_width_of[DType.uint32]()
    var pos = 0
    var acc = SIMD[DType.uint32, width](0)
    while pos < src.size:
        src.select(pos)
        var span = src.view(pos)
        var n = src.limit - pos
        var i = 0
        while i + width <= n:
            acc += (
                span.unsafe_ptr()
                .unsafe_load[width=width, alignment=1](i)
                .cast[.uint32]()
            )
            i += width
        for j in range(i, n):
            acc[0] += UInt32(span[j])
        pos = src.limit
    return acc.reduce_add()


def main() raises:
    var args = argv()
    if (
        len(args) < 3
        or len(args) > 6
        or not (args[2] == "cpu" or args[2] == "gpu")
    ):
        raise Error(
            "throughput FILE cpu|gpu [auto|mmap|uring|direct|pread]"
            " [WINDOW_MiB] [RUNS]"
        )
    var method = ReadMethod.parse(args[3]) if len(args) > 3 else ReadMethod.auto
    var width = Int(args[4]) if len(args) > 4 else 8
    var runs = Int(args[5]) if len(args) > 5 else 1
    if runs < 1 or width < 1 or width > 1024:
        raise Error("Invalid window size or run count")
    var start = perf_counter()
    var file = FileWindows(args[1], method=method, window_bytes=width << 20)
    if args[2] == "gpu":
        comptime if try_default_accelerator_succeeds():
            var ctx = DeviceContext()
            file.attach(ctx)
            measure(file, ctx, runs, start)
        else:
            raise Error("No GPU in this build")
    else:
        measure(file, NoneType(), runs, start)


def measure[
    C: Movable & Deinitable, //
](mut file: FileWindows, context: C, runs: Int, start: Float64) raises:
    var setup = perf_counter() - start
    var first: UInt32 = 0
    for i in range(runs):
        var t = perf_counter()
        var value: UInt32
        comptime if C == NoneType:
            value = cpu(file)
        else:
            ref ctx = rebind[DeviceContext[]](context)
            var sink = Checksum(ctx)
            file.stream(sink)
            value = sink.read(ctx)
        var elapsed = perf_counter() - t
        if i and value != first:
            raise Error("Checksum changed between reads")
        first = value
        print(
            "backend",
            "cpu" if C == NoneType else "gpu",
            "io",
            file.method,
            "transfer",
            file.transfer_kind(),
            "bytes",
            file.size,
            "run",
            i + 1,
            "setup_s",
            setup,
            "seconds",
            elapsed,
            "GBps",
            Float64(file.size) / max(elapsed, 1e-9) / 1e9,
            "checksum",
            value,
        )

# expect: use of uninitialized value 'host'
from flywheel import HostWindow
from max.gpu.host import DeviceBuffer, DeviceContext


def touch(
    ctx: DeviceContext[],
    var host: HostWindow[.uint32],
    gpu: DeviceBuffer[.uint32],
) raises:
    var values = host.span()
    var copy = host^.download(ctx, gpu)
    print(values[0])
    _ = copy^.wait()


def main():
    pass

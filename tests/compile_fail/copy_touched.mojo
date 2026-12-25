# expect: use of uninitialized value 'host'
from flywheel import HostWindow
from max.gpu.host import DeviceBuffer, DeviceContext


def touch(
    ctx: DeviceContext[],
    var host: HostWindow[.uint32],
    gpu: DeviceBuffer[.uint32],
) raises:
    var copy = host^.upload(ctx, gpu)
    host.span()[0] = 1
    host = copy^.wait()


def main():
    pass

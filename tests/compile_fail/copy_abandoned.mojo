# expect: abandoned without being explicitly destroyed: call wait() to get the host window back
from flywheel import HostWindow
from max.gpu.host import DeviceBuffer, DeviceContext


def forget(
    ctx: DeviceContext[],
    var host: HostWindow[.uint32],
    gpu: DeviceBuffer[.uint32],
) raises:
    var copy = host^.upload(ctx, gpu)


def main():
    pass

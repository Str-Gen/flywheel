# expect: identical(origin_of(parts["element"]), origin_of(storage["element"]))
from max.gpu.host import DeviceBuffer, DeviceContext
from flywheel import BatchFeed, BatchReader, Sample, SampleInfo


def main() raises:
    var storage = List[SampleInfo]()
    var saved = ImmSpan(storage)

    def hold(
        ctx: DeviceContext[],
        parts: List[SampleInfo],
        data: DeviceBuffer[.uint8],
    ) raises {mut saved}:
        saved = Span(parts)

    var reader = BatchReader(["input.bin"])
    var feed = BatchFeed(DeviceContext(), reader)
    feed.send(reader, [Sample(0)], hold)
    print(saved[0].count)

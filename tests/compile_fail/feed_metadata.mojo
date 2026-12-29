# expect: identical(origin_of(batch.origin), origin_of(storage["element"]))
from max.gpu.host import DeviceContext
from flywheel import BatchFeed, BatchReader, DeviceBatch, Sample, SampleInfo


def main() raises:
    var storage = List[SampleInfo]()
    var saved = ImmSpan(storage)

    def hold(ctx: DeviceContext[], batch: DeviceBatch[_]) raises {mut saved}:
        saved = batch.samples

    var reader = BatchReader(["input.bin"])
    var feed = BatchFeed(DeviceContext(), reader)
    feed.send(reader, [Sample(0)], hold)
    print(saved[0].count)

# expect: identical(origin_of(batch.origin), origin_of(storage["element"]))
from flywheel import Batch, BatchReader, Sample


def main() raises:
    var storage = List[Byte]()
    var saved = ImmSpan(storage)

    def capture(batch: Batch[_]) raises {mut saved}:
        saved = batch[0]

    var reader = BatchReader(["input.bin"])
    reader.for_each([Sample(0)], 1, capture)
    print(saved[0])

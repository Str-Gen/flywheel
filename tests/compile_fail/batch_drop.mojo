# expect: use of uninitialized value 'reader'
from flywheel import BatchReader, Sample


def release(var reader: BatchReader):
    print(reader.batch_bytes())


def main() raises:
    var reader = BatchReader(["input.bin"])
    var old = reader.read([Sample(0)])[0]
    release(reader^)
    print(old[0])

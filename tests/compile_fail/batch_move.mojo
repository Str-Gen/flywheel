# expect: use of uninitialized value 'reader'
from flywheel import BatchReader, Sample


def main() raises:
    var reader = BatchReader(["input.bin"])
    var old = reader.read([Sample(0)])[0]
    var other = reader^
    print(old[0])
    print(other.batch_bytes())

# expect: use of invalidated interior reference 'reader["window"]'
from flywheel import BatchReader, Sample


def main() raises:
    var reader = BatchReader(["input.bin"])
    var old = reader.read([Sample(0)])[0]

    def consume() {imm old}:
        print(old[0])

    reader.submit([Sample(0)])
    consume()

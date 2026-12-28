# expect: use of invalidated interior reference 'reader["window"]'
from flywheel import BatchReader, Sample


def main() raises:
    var reader = BatchReader(["input.bin"])
    var old = reader.read([Sample(0)]).samples
    reader.submit([Sample(0)])
    print(old[0].count)

"""Run every Mojo example in the README on a generated input."""

import argparse
import random
import re
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--cpu", action="store_true", help="Skip examples that need a GPU")
    cli.add_argument("--devices", type=int, choices=(1, 2), default=1)
    args = cli.parse_args()

    rng = random.Random(7)
    # Two full default windows and a tail without a final newline.
    lines = [rng.randbytes(rng.randrange(400)).replace(b"\n", b"n") for _ in range(100000)]
    data = b"\n".join(lines) + b"tail"
    assert len(data) > 2 * (8 << 20)
    expected = {
        "sum of all bytes:": str(sum(data)),
        "first footer byte:": str(data[-4]),
        "first GPU byte:": str(data[0]),
        "packed bytes:": "6",
        "grouped bytes:": "7",
        "same header:": "True",
        "next offset:": "0",
        "lines:": str(len(lines)),
        "longest line:": str(max(map(len, data.split(b"\n")))),
        "last value:": "4095",
        "uppercase bytes:": str(sum(data.upper())),
    }
    blocks = re.findall(r"^```mojo\n(.*?)^```", (ROOT / "README.md").read_text(), re.M | re.S)
    assert blocks, "No examples found"
    seen = set()
    ran = 0
    with tempfile.TemporaryDirectory() as folder:
        (Path(folder) / "input.bin").write_bytes(data)
        for block in blocks:
            if args.cpu and "max.gpu" in block:
                continue
            if args.devices == 1 and "DeviceContext(1)" in block:
                # Two contexts on one GPU only support the staged path.
                block = block.replace("DeviceContext(1)", "DeviceContext(0)")
                assert "(a, b)" in block
                block = block.replace("(a, b)", "(a, b, method=.staged)")
                print("Two-GPU example runs staged on one GPU")
            source = Path(folder) / "example.mojo"
            source.write_text(block)
            output = subprocess.run(
                ["mojo", "run", "-I", ROOT / "src", "-I", ROOT / "deps/io_uring", source],
                cwd=folder, check=True, stdout=subprocess.PIPE, text=True,
            ).stdout
            for label, value in expected.items():
                if label in output:
                    assert output.split(label)[1].split()[0] == value, output
                    seen.add(label)
            ran += 1
    required = set(expected)
    if args.cpu:
        required -= {"last value:", "uppercase bytes:", "first GPU byte:"}
    assert required <= seen, f"No example printed {required - seen}"
    print(f"{ran} of {len(blocks)} README examples passed")


if __name__ == "__main__":
    main()

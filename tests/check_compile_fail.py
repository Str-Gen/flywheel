"""Check that misuse is rejected with the message named on each file's first line."""

import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    failed = 0
    paths = sorted((ROOT / "tests/compile_fail").glob("*.mojo"))
    assert paths, "No programs to check"
    with tempfile.TemporaryDirectory() as folder:
        for path in paths:
            marker, expected = path.read_text().splitlines()[0].split(": ", 1)
            assert marker == "# expect", path
            result = subprocess.run(
                ["mojo", "build", "-I", ROOT / "src", "-I", ROOT / "deps/io_uring", path, "-o", Path(folder) / "probe"],
                capture_output=True, text=True,
            )
            output = result.stdout + result.stderr
            if result.returncode == 0:
                print(f"{path.name}: compiled, but must not")
            elif expected not in output:
                print(f"{path.name}: expected {expected!r}, got:\n{output}")
            else:
                continue
            failed += 1
    print(f"{len(paths) - failed} of {len(paths)} programs rejected as expected")
    sys.exit(failed > 0)


if __name__ == "__main__":
    main()

# Positioned reads into a Flywheel stream

Use this optional module on Linux x86-64 when an application knows which
ranges it needs. It joins two existing contracts. `PositionedReader` owns
the file I/O queue and writes to a caller-supplied span. `PositionedFeed`
owns the span's storage and the corresponding device slot. The adapter
uses the reader's syscall definitions and introduces no Linux ABI types.
The normal `FileWindows` implementation is independent of this integration.

```mojo
from flywheel import DeviceConsumer
from io_uring import FileRange, PositionedReader
from max.gpu.host import DeviceContext
from positioned_feed import PositionedFeed
from std.io import FileHandle


def run(
    ctx: DeviceContext[], file: FileHandle, mut sink: Some[DeviceConsumer]
) raises:
    var feed = PositionedFeed(ctx, PositionedReader(), 8 << 20, slots=2)
    var ranges: Array[FileRange, 3] = [
        FileRange(4096, 1024), FileRange(0, 512), FileRange(4096, 5)
    ]
    feed.stream(file, Span(ranges), sink)
```

`PositionedReader()` raises an error if io_uring is unavailable. Pass
`allow_fallback=True` to use `pread` instead. `feed.method()` reports which
one is in use.

The example delivers 1,541 bytes starting at logical offset zero. Offsets
describe the concatenation. Duplicate source bytes appear twice. A consumer
can receive multiple ranges together and a range can span multiple calls.
The file must stay stable. These exact reads preserve its file position.

The feed checks the full request list for negative lengths and overflow
before the first delivery. Empty ranges are skipped. The default read
chunk is 1 MiB and a batch includes up to 32 pieces. A short file raises
an error. A failed batch is never sent. Earlier complete batches may
already have reached the consumer, so applications requiring atomic output
must hold their results until `stream` succeeds.

## Storage and backpressure

For a width of W and S slots, budget S × W bytes on the host and again
on the device, plus alignment, queues, consumer allocations and possible
runtime pools. Each host slot uses [HostWindow](../../README.md).
`registered_slots()` counts the private mappings registered with MAX.
Kernel fixed-buffer registration is a separate choice in the I/O library.

The stream is exclusive to the application for the call. A host slot waits
only for the event after its last upload. The next upload to the same device
slot is ordered after its consumer on that stream. The consumer must enqueue
all work there and release the supplied view on return. A final fence drains
all work, including on cancellation. The original error takes precedence.
If that fence failed, the feed retries it before accepting another fill.

The path includes a host read and a device upload. Even when registration
succeeds, this experiment does not demonstrate direct storage-to-device I/O.

## Build and verification

Use a separate `io_uring` checkout with `FileRange.total_bytes` and
`PositionedReader.read_many_into_at`. This version was tested with commits
`82f3525` and `a6117dd`, which are newer than `main` (`fffa66a`). It needs
`82f3525` or later, where offsets are `Int` and `allow_fallback` replaces
`require_ring`. From the
Flywheel directory, set `IO` to that checkout and use Mojo 1.3.0 and
MAX 26.8.0. No dependency changes to either environment are needed.

```sh
p=integrations/positioned
pixi run --locked mojo run -D ASSERT=all -I src -I "$IO" "$p/test_feed.mojo" --require-ring
pixi run --locked build
pixi run --locked --manifest-path "$IO/pixi.toml" build
pixi run --locked mojo run -D ASSERT=all -I build -I "$IO/build" "$p/test_feed.mojo" --require-ring
pixi run --locked mojo build -I build -I "$IO/build" -I examples "$p/benchmark.mojo" -o build/feed-ranges
```

On a host that denies ring setup, replace `--require-ring` with
`--require-fallback`. The latter verifies that `allow_fallback=True` selects
`pread`.
Both tests also force a synchronous reader. Each verifies every byte in
logical order with guard bytes, zero-length and overlapping ranges,
partial tails, an invalid late offset, cancellation after a queued copy,
unexpected EOF and reuse with one, two and three slots.

## Measure a file

```sh
build/feed-ranges "$FILE" auto 64 2048 2 permuted 3
build/feed-ranges "$FILE" pread 1024 24576 3 sequential 3
```

Sizes are in KiB. Use `uring` to reject fallback. The permuted schedule
alternates blocks from the lower and upper halves. Both orders read
every byte once per trial and return its additive checksum modulo 2³².
Verify that checksum independently. The byte-order test above catches
permutations that a sum cannot detect.

The measurement includes filling slots, host-to-device copies, device
checksum kernels, the final fence and a scalar readback. It excludes
context setup, slot creation, range construction and the untimed allocation
and zeroing of the checksum. Trial zero warms each process. Use independent
fresh processes to estimate variability.

### One-reader H200 measurements

This compares **buffering** on one Xeon Platinum 8480C host with one H200.
The input was a stable 686,293,224-byte tmpfs file. The allocation denied
ring setup. Every worker reported `pread` and every host slot registered
with MAX. These are memory-backed file reads with a single reader. They
include the upload and checksum. They cannot establish disk throughput,
ring speed or a direct storage-to-device path.

The table reports decimal GB/s, median ± sample SD across seven fresh
processes per configuration. Within each process use the median of trials
1–3. One additional process per setting warmed the system. Shuffle all
18 settings within each round. The driver used seed 1376. All 144 processes
returned 4,123,146,633 on every pass, including the first pass, matching
an independent byte sum. The file SHA-256 was
`32ecb4dea1f5f39c7cb4082b1a52fbd4baa93e6ed8016ed47588870c06a490ec`.

| Order | Request | Slot size | One slot | Two slots | Three slots |
|---|---:|---:|---:|---:|---:|
| Sequential | 4 KiB | 128 KiB | 3.00 ± 0.21 | 3.57 ± 0.31 | 3.05 ± 0.26 |
| Alternating halves | 4 KiB | 128 KiB | 3.03 ± 0.21 | 3.52 ± 0.28 | 3.50 ± 0.28 |
| Sequential | 64 KiB | 2 MiB | 4.47 ± 0.48 | 3.87 ± 0.55 | 4.82 ± 0.50 |
| Alternating halves | 64 KiB | 2 MiB | 4.42 ± 0.43 | 3.83 ± 0.55 | 4.83 ± 0.50 |
| Sequential | 1 MiB | 24 MiB | 4.62 ± 0.48 | 4.99 ± 0.46 | 4.91 ± 0.05 |
| Alternating halves | 1 MiB | 24 MiB | 4.62 ± 0.37 | 5.00 ± 0.45 | 4.91 ± 0.06 |

The preferred depth depends on the request. With 1 MiB sequential reads
the third slot reduced variability. It raised median process peak RSS from
187.25 to 210.00 MiB and setup time from 18.48 to 25.44 ms, with little
change in median throughput. For 64 KiB reads even the direction of the
change from one to two slots reversed. Keep depth configurable. The
source and package tests also exercised actual ring reads on a separate
Linux host and checked the full logical byte order there and on the
fallback path.

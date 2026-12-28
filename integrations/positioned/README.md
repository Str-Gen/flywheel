# Positioned reads into a Flywheel stream

For an ordered batch of whole files or ranges with preserved sample
boundaries, start with [BatchReader and BatchFeed](../../docs/batches.md).
This lower-level example takes an already open file and a caller-supplied
`PositionedReader`. A single range can span several device callbacks.

Use this optional module on Linux when an application knows which
ranges it needs. It joins two existing contracts. `PositionedReader` owns
the file I/O queue and writes to a caller-supplied span. `PositionedFeed`
owns the span's storage and the corresponding device slot. The adapter
uses the reader's syscall definitions and introduces no Linux ABI types.
`FileWindows` uses the same package, but not this module.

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

`stream` also takes a `DirectFile` from `io_uring`, which bypasses the page
cache. For large random reads from a fast disk this was up to 1.7 times as fast
in [our measurements](#buffered-and-direct-reads). Ranges that are multiples of
4096 bytes avoid an extra copy.

The example delivers 1,541 bytes starting at logical offset zero. Offsets
describe the concatenation. Duplicate source bytes appear twice. A consumer
can receive multiple ranges together and a range can span multiple calls.
The file must stay stable. These exact reads preserve its file position.

The feed checks the full request list for negative lengths and overflow
before the first delivery. Empty ranges are skipped. The default read
chunk is 1 MiB. A batch packs up to 4,096 pieces into one slot, and the
reader keeps up to 32 reads in flight. A short file raises an error. A failed batch is never sent. Earlier complete batches may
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

This uses the [`io_uring`](https://github.com/Str-Gen/io_uring) v0.3.0 that
Flywheel pins, Mojo 1.3.0 and MAX 26.8.0. Pixi installs the toolchain from the
lock file. From a fresh clone:

```sh
git clone --recurse-submodules https://github.com/Str-Gen/flywheel.git
cd flywheel
pixi run --locked build
```

Test against the sources, then against the built packages, and build the
benchmark:

```sh
p=integrations/positioned
pixi run --locked mojo run -D ASSERT=all -I src -I deps/io_uring "$p/test_feed.mojo" --require-ring
pixi run --locked mojo run -D ASSERT=all -I build "$p/test_feed.mojo" --require-ring
pixi run --locked mojo build -I build -I examples "$p/benchmark.mojo" -o build/feed-ranges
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
build/feed-ranges "$FILE" uring 4 8192 2 shuffled 3 cold
build/feed-ranges "$FILE" direct 1024 32768 2 shuffled 3 cold
```

Sizes are in KiB. Use `uring` to reject fallback. The permuted schedule
alternates blocks from the lower and upper halves, which kernel readahead
handles well. The shuffled schedule is a fixed random order. Add `cold` to
evict the file from the page cache before every trial. All orders read
every byte once per trial and return its additive checksum modulo 2³².
Verify that checksum independently. The byte-order test above catches
permutations that a sum cannot detect.

The measurement includes filling slots, host-to-device copies, device
checksum kernels, the final fence and a scalar readback. It excludes
context setup, slot creation, range construction and the untimed allocation
and zeroing of the checksum. Trial zero warms each process. Use independent
fresh processes to estimate variability.

### Buffered and direct reads

A 1 GiB file on the NVMe drive described below, evicted before every trial and
read with `io_uring` v0.3.0. Decimal GB/s, medians of three processes (two for
32 MiB slots) with three trials each:

| Order | Request | Buffered, 2 × 8 MiB | Direct, 2 × 8 MiB | Direct, 2 × 32 MiB |
|---|---:|---:|---:|---:|
| Shuffled | 4 KiB | 0.754 | 0.752 | 0.755 |
| Shuffled | 64 KiB | 1.329 | 1.468 | **1.634** |
| Shuffled | 1 MiB | 1.735 | 2.972 | **3.290** |

The reader finishes one slot before it starts the next, so larger slots keep the
drive busier. For cached files, keep the slots at 8 MiB and use buffered reads.
Buffered reads were within 3% of v0.1.0 in every case.

### NVMe and SATA measurements

These compare the reader before it refilled its queue (`8b8d2f5`) with v0.1.0,
and a limit of 32 ranges per slot with the current 4,096. The host has a Ryzen 9
5950X, an RTX 5090, a Samsung 970 EVO (NVMe) and a Samsung 870 EVO (SATA), with
btrfs on LUKS and Linux 7.3. The input was 1 GiB of random bytes, read with
buffered io_uring. The table reports decimal GB/s, median ± sample SD of each
process's median of three trials, over seven fresh processes (five on SATA) in
shuffled order. The warm rows come from a separate run of 24 processes with nine
trials each. Every checksum matched.

| Disk, cache | Order | Request | Slots | 32, before | 32, v0.1.0 | 4,096, before | 4,096, v0.1.0 |
|---|---|---:|---:|---:|---:|---:|---:|
| NVMe, cold | Shuffled | 4 KiB | 2 × 8 MiB | 0.437 ± 0.003 | 0.437 ± 0.002 | 0.450 ± 0.002 | **0.769 ± 0.005** |
| NVMe, cold | Shuffled | 64 KiB | 2 × 8 MiB | 0.909 ± 0.009 | 0.906 ± 0.007 | 0.909 ± 0.008 | **1.348 ± 0.006** |
| NVMe, cold | Alternating halves | 4 KiB | 2 × 8 MiB | 3.503 ± 0.006 | 3.504 ± 0.008 | 3.523 ± 0.008 | 3.519 ± 0.023 |
| NVMe, cold | Sequential | 1 MiB | 3 × 24 MiB | 3.146 ± 0.009 | 3.145 ± 0.006 | 3.145 ± 0.004 | 3.141 ± 0.009 |
| NVMe, cold | Sequential | 8 MiB | 2 × 64 MiB | 3.155 ± 0.013 | 3.252 ± 0.012 | 3.145 ± 0.011 | 3.240 ± 0.015 |
| SATA, cold | Shuffled | 4 KiB | 2 × 8 MiB | 0.229 ± 0.000 | 0.229 ± 0.000 | 0.232 ± 0.000 | **0.291 ± 0.000** |
| SATA, cold | Shuffled | 64 KiB | 2 × 8 MiB | 0.464 ± 0.001 | 0.463 ± 0.001 | 0.465 ± 0.001 | **0.510 ± 0.001** |
| SATA, cold | Sequential | 1 MiB | 3 × 24 MiB | 0.567 ± 0.001 | 0.567 ± 0.000 | 0.568 ± 0.001 | 0.567 ± 0.001 |
| SATA, cold | Sequential | 8 MiB | 2 × 64 MiB | 0.568 ± 0.001 | 0.570 ± 0.001 | 0.568 ± 0.001 | 0.570 ± 0.001 |
| Warm | Shuffled | 4 KiB | 2 × 8 MiB | 4.97 ± 0.25 | 4.99 ± 0.27 | 6.18 ± 0.40 | 6.23 ± 0.36 |
| Warm | Alternating halves | 4 KiB | 2 × 8 MiB | 5.47 ± 0.18 | 5.47 ± 0.18 | 6.86 ± 0.19 | 6.89 ± 0.24 |
| Warm | Shuffled | 64 KiB | 2 × 8 MiB | 10.22 ± 0.53 | 10.21 ± 0.55 | 10.25 ± 0.36 | 10.55 ± 0.66 |
| Warm | Sequential | 1 MiB | 3 × 24 MiB | 8.46 ± 0.36 | 8.42 ± 0.44 | 8.43 ± 0.37 | 8.47 ± 0.39 |

Refilling only helps when one call holds more than 32 reads that wait on the
disk. Small random reads gain most. Sequential 1 MiB reads and cached data gain
nothing from it. Packing more ranges into a slot also means fewer uploads, which
is what speeds up small cached reads.

### One-reader H200 measurements

This compares **buffering** on one Xeon Platinum 8480C host with one H200.
The input was a stable 686,293,224-byte tmpfs file. The allocation denied
ring setup. Every worker reported `pread` and every host slot registered
with MAX. These are memory-backed file reads with a single reader. They
include the upload and checksum. They cannot establish disk throughput,
ring speed or a direct storage-to-device path.

These runs used at most 32 ranges per slot. The table reports decimal GB/s,
median ± sample SD across seven fresh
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

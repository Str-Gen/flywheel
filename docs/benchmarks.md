# Benchmarks

For ordered batches and the latest sequential scan comparison, see
[batch throughput and latency](batch-results.md). The single-file
experiments below use the machines and software versions named in each
section. For an introduction to the library, start with the
[README](../README.md).

## Reproduce the throughput test

From the repository root, use Python 3.9 or newer to generate a temporary
file in the filesystem of interest. The default 2 GiB plus 983 bytes covers
a partial final window. The script compares each result with the checksum
computed while writing and excludes one warm-up per mode.

```sh
pixi run --locked build-bench
python examples/bench.py --directory . --io auto mmap pread
# Linux with io_uring and a filesystem supporting O_DIRECT
python examples/bench.py --backends gpu --io mmap uring direct pread --evict
```

The optional second run rotates modes and requests `POSIX_FADV_DONTNEED`
on this generated file only. This is a cache eviction hint. Its result can
include cache hits and first-kernel overhead. Throughput includes reading
every byte, transferring it when needed, and computing the checksum. File
creation, context setup and registering memory are timed separately by the
example or performed outside the measurement.

On the local Ryzen 9 5950X and RTX 5090 with PCIe 4.0 ×16 and a Btrfs
filesystem on a Samsung 970 EVO, the checksum of 2,147,484,631 bytes was
`3226356160` on every run. These are medians of five measurements per mode
with 8 MiB windows, using the Linux command above with `--backends cpu gpu` on
2026-12-26.

| Method | CPU, warm | CPU, after eviction hint | GPU, warm | GPU, after eviction hint |
| --- | ---: | ---: | ---: | ---: |
| `mmap` | 22.72 | 3.31 | 14.04 | 3.17 |
| `uring` | 23.57 | 3.57 | 18.20 | 3.51 |
| `direct` | 3.60 | 3.58 | 3.55 | 3.54 |
| `pread` | 13.13 | 3.19 | 17.67 | 3.24 |

All rates are in GB/s. The GPU copied from pinned memory, except with `mmap`.

These are full-read rates for this machine. A parser that skips payload
pages can favor a different transport. Measure with the intended file size
and cache state before choosing an explicit mode.

## Replacing the built-in ring

Flywheel used its own io_uring code until it switched to the `io_uring` package
at v0.3.0. Both builds read a 4 GiB file in alternation on the machine above.
Decimal GB/s, before → after. Values are medians of five rounds, or of three for
32 MiB windows and for buffered and cached 128 MiB windows.

| Cache, window | CPU `uring` | CPU `direct` | GPU `uring` | GPU `direct` |
| --- | ---: | ---: | ---: | ---: |
| Cold, 8 MiB | 3.42 → 3.61 | 3.02 → 3.61 | 3.18 → 3.57 | 3.06 → 3.57 |
| Cold, 128 MiB | 3.35 → 3.27 | 2.31 → 3.57 | | 3.51 → 3.56 |
| Cached, 8 MiB | 23.14 → 23.88 | | 17.54 → 18.34 | |
| Cached, 32 MiB | 11.35 → 11.22 | | 12.77 → 12.83 | |
| Cached, 128 MiB | 9.42 → 8.31 | | 10.58 → 8.88 | |

- **3.6 GB/s is the most this drive delivered in any test.** A SATA SSD stayed
  at its limit of 0.56 to 0.57 GB/s with both.
- **Cached windows of 64 MiB and more got 10 to 16% slower**, because only 32
  pieces run at once. Allowing more slowed cold buffered reads by up to 26%.
  Windows of 8 MiB are more than twice as fast anyway.

## Feeding multiple accelerators

Use a private file with enough windows to give every device work.

```sh
pixi run --locked build-feed
# File, method, MiB per window, readers per device, devices, measured runs
build/feed /path/to/fixture pread 32 32 1 5
build/feed /path/to/fixture pread 32 16 2 5
# Optional trailing arguments select lookahead bytes, transfer, first device.
build/feed /path/to/fixture pread 24 64 1 3 262168 pinned 1
build/feed /path/to/fixture pread 24 32 2 3 262168 pinned 0
pixi run --locked test-feed --devices 2 --require pinned shared
```

This benchmark splits one file on window boundaries. Each worker owns a
descriptor, a pair of staging slots, a device context and a byte-sum
reduction. Trial zero warms each path. The reported rate counts file
bytes once, using the elapsed time until all device workers have joined.
Compare the combined checksum with the CPU mmap benchmark and the single
device result. The test includes file reads, copies and the checksum.
An attached discrete GPU with pinned slots still reads through host RAM.

The optional transfer argument accepts `auto`, `pinned` or `shared`.
An explicit path must work on every selected device. Lookahead bytes
increase the read and, for pinned copies, upload volume. They never
enter the checksum twice. `first_s` and `last_s` measure the workers
assigned to the first and last device. Use zero runs to verify one
complete read without reporting timings. Omit `--require` in the test
to allow the platform default. The [window study](https://github.com/Str-Gen/mojopps/blob/b066b348d045b57749d2ffa4b92b87adba2a1f3e/bench/results/windows.md)
compares read scheduling, allocation and complete file processing.

## Fresh-process allocation measurements

```bash
pixi run --locked build-allocation
python examples/bench_allocation.py build/allocation.jsonl
```

Use a new output file. On Linux the driver rotates three fresh processes
and records GNU time's peak RSS. The first rotation warms up the system.
Each measured process initializes one context and a device buffer before
timing its first host allocation. Transfer loops use the same validated
buffer, with one fence after all copies in each direction. Wall time
includes process startup, verification and teardown. Unregistered host
memory can defer first touch beyond the allocation interval.

Medians ± sample SD for seven processes on Linux x86-64, RTX 5090,
driver 620.85.02, Mojo 1.3.0 and MAX 26.8.0. The 4 KiB test uses
1,024 copies per direction and the 16 MiB test uses 32. The registered
trials all used the private mapping. Peak memory covers the whole
process, including the runtime. These runs include the [large-page
hint](batch-storage.md#allocations-and-registration) on the 16 MiB private
mapping. The previous registered median was 4.90 ms on this host.

| Size | Method | Allocation ms | Peak MiB | H2D GB/s | D2H GB/s |
|---|---|---:|---:|---:|---:|
| 4 KiB | Registered | 0.097 ± 0.002 | 206.80 ± 0.27 | 2.46 ± 0.05 | 2.56 ± 0.03 |
| 4 KiB | MAX host buffer | 505.94 ± 1.57 | 1517.39 ± 0.49 | 2.47 ± 0.02 | 2.60 ± 0.02 |
| 4 KiB | Pageable | 0.014 ± 0.005 | 207.07 ± 0.31 | 2.34 ± 0.01 | 0.76 ± 0.01 |
| 16 MiB | Registered | 0.994 ± 0.025 | 222.70 ± 0.23 | 25.16 ± 1.25 | 28.641 ± 0.003 |
| 16 MiB | MAX host buffer | 505.49 ± 9.90 | 1516.96 ± 0.44 | 24.17 ± 0.36 | 28.64 ± 0.07 |
| 16 MiB | Pageable | 0.016 ± 0.002 | 222.59 ± 0.24 | 21.42 ± 0.27 | 13.81 ± 0.17 |

These first-allocation costs depend on the allocator, backend and driver.
Already warmed processes may reuse an existing pool. Budget for page
rounding and any runtime allocation in addition to the logical payload.

An earlier run on one H200 SXM, driver 580.178.04, used the same compiler
and repetition counts before the large-page hint. All requested private
registrations succeeded.

| Size | Method | Allocation ms | Peak MiB | H2D GB/s | D2H GB/s |
|---|---|---:|---:|---:|---:|
| 4 KiB | Registered | 0.111 ± 0.894 | 136.50 ± 0.85 | 1.74 ± 0.06 | 1.91 ± 0.08 |
| 4 KiB | MAX host buffer | 403.19 ± 5.26 | 1447.25 ± 0.85 | 1.64 ± 0.06 | 1.77 ± 0.08 |
| 4 KiB | Pageable | 0.018 ± 0.005 | 136.50 ± 0.85 | 1.78 ± 0.12 | 0.48 ± 0.01 |
| 16 MiB | Registered | 4.50 ± 0.24 | 154.00 ± 0.94 | 55.23 ± 0.08 | 54.57 ± 0.16 |
| 16 MiB | MAX host buffer | 405.60 ± 14.71 | 1447.25 ± 0.94 | 55.19 ± 0.08 | 54.59 ± 0.14 |
| 16 MiB | Pageable | 0.020 ± 0.003 | 152.25 ± 0.94 | 17.44 ± 0.27 | 16.50 ± 0.49 |

## Two-device fallback

The [duplex probe](https://github.com/Str-Gen/mojopps/blob/b066b348d045b57749d2ffa4b92b87adba2a1f3e/bench/hardware.md) compared a single slot with
three slots on the same pair of H200s. These are medians and sample SDs
in decimal GB/s across seven blocks after one warmup. Each block checks
every destination word. The duplex columns count both directions once,
even though staging moves every transferred byte twice. The single-send
columns measure GPU 0 to GPU 1.

| Bytes each way | Window MiB | Copies | Single slot, send | Three slots, send | Single slot, duplex | Three slots, duplex |
|---:|---:|---:|---:|---:|---:|---:|
| 4,194,316 | 16 | 80 | 24.26 ± 0.02 | 33.59 ± 0.04 | 47.48 ± 0.07 | 58.83 ± 0.06 |
| 8,388,660 | 4 | 36 | 23.42 ± 0.02 | 38.34 ± 0.06 | 45.44 ± 0.03 | 68.17 ± 0.12 |
| 16,777,216 | 16 | 32 | 26.69 ± 0.03 | 43.73 ± 0.04 | 50.79 ± 0.13 | 79.50 ± 0.04 |
| 67,108,864 | 32 | 12 | 27.17 ± 0.03 | 48.97 ± 0.29 | 51.41 ± 0.13 | 87.53 ± 0.37 |
| 134,217,728 | 16 | 12 | 26.74 ± 0.05 | 50.23 ± 0.16 | 50.90 ± 0.04 | 86.56 ± 0.20 |

These runs used the serial implementation at `d2b2a29` and the initial
three-slot implementation. Select `link-serial` and `link-overlap` in the
probe to compare the strategies in one build. Chunks are capped at 2 MiB.
Forcing this strategy at 1 MiB per direction lowered duplex throughput to
20.91 GB/s in an earlier sweep. With the size check, the two builds gave
33.51 ± 0.31 and 33.49 ± 0.02 GB/s at 1 MiB. Both used one slot.

A separate large-size check ran two copies of 1 GiB per block with
a 16 MiB window. Over seven measured blocks, the single slot and
three slots delivered 26.80 ± 0.02 and 51.18 ± 0.01 GB/s one way,
51.20 ± 0.06 and 90.50 ± 0.04 GB/s duplex. These rates count useful
payload. The host sees a download and an upload for each byte.

## Short transfers

The original three-slot implementation targeted at least six chunks.
Every extra chunk requires two event waits when its slot cycles. A
second sweep compared it with the current adaptive count. Both used
the same H200 pair, 16 MiB windows and the same checked UInt32 probe.
These are medians ± sample SD in GB/s over seven blocks after one warmup.
Duplex counts the sum of payloads. Single-send uses device 0 as source.

| MiB each way | Copies | Six, send | Adaptive, send | Six, duplex | Adaptive, duplex |
|---:|---:|---:|---:|---:|---:|
| 2 | 104 | 25.19 ± 0.04 | 26.44 ± 0.03 | 38.60 ± 0.34 | 47.94 ± 0.05 |
| 2.5 | 96 | 28.30 ± 0.04 | 28.40 ± 0.04 | 45.42 ± 0.43 | 51.93 ± 0.51 |
| 3 | 80 | 30.81 ± 0.05 | 29.80 ± 0.04 | 51.48 ± 1.51 | 54.94 ± 0.60 |
| 4 | 72 | 33.58 ± 0.04 | 33.16 ± 0.03 | 58.68 ± 0.04 | 60.14 ± 0.66 |
| 16 | 36 | 43.49 ± 0.07 | 43.55 ± 0.03 | 79.51 ± 0.09 | 79.54 ± 0.12 |

Some single sends slowed down. The main gain was in duplex transfer
near the 2 MiB threshold, where the one-slot control delivered
41.81 ± 0.06 GB/s. At 1 MiB a prototype with an earlier threshold
helped a single send but transfer direction and launch overhead mattered.
The default still avoids creating extra streams below 2 MiB.

From the mojopps repository root, follow the [probe build](https://github.com/Str-Gen/mojopps/blob/b066b348d045b57749d2ffa4b92b87adba2a1f3e/bench/hardware.md)
and run `build/duplex link-overlap 524288 104 16 1 7`. Repeat with
`link-serial` for one slot. Use `a692c37` for the six-chunk control.
See [consumer measurements](https://github.com/Str-Gen/mojopps/blob/b066b348d045b57749d2ffa4b92b87adba2a1f3e/bench/results/windows.md#short-duplex-transfers)
for the effect on training and packet processing.

## Earlier registration measurements

On this pair of H200s, the staged link exchanged 128 MiB in each direction
at 50.84 ± 0.08 GB/s combined. Five timed blocks each ran 24 exchanges.
A single direction sustained 26.89 ± 0.01 GB/s. With four bytes per
direction an exchange took 21.86 ± 0.01 µs (1,024 exchanges per block).
NVLink byte counters did not move during these tests.

The full packet processing test used `aeb3d0b` with and without this
Flywheel change. Both ran the same 100 million mixed header records from
[the workload matrix](https://github.com/Str-Gen/mojopps/blob/b066b348d045b57749d2ffa4b92b87adba2a1f3e/bench/traffic.md) on tmpfs with full RustiFlow
CSV directed to the null device. The sorted output digests also matched
on a separate materialized run. Use the same input and the command below
for each executable. Rotate the programs, discarding one warmup each.

```bash
build/mojopps --backend gpu --threads 64 --io pread --window-mib 24 \
  --gpu-memory-mib 24576 --gpu-stream-keys 550000 --gpu-tile-mib 1536 \
  --gpus 2 --gpu-exchange staged --header --stats -f rustiflow \
  --output csv --export-path /dev/null --length-source wire "$RAM/hundred--1.pcap"
```

With nine timed runs, median wall time fell from 2.881 ± 0.093 to
1.826 ± 0.053 s, or 34.71 to 54.76 Mpps. The median exchange phase,
including staging setup, fell from 0.926 to 0.109 s. The program reported
3,199,972,416 staged payload bytes. This path copies via pinned host
memory. Every byte crosses the host link twice.

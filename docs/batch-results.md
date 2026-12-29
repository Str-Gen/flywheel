# Batch throughput and latency

For a single sequential scan, start with `FileWindows`. For a known
group of records, use `BatchReader.read`. When you know several groups
ahead, `for_each` lets the reader overlap the next one with your callback.
On machine A, the warm indexed image workload reached 16.98 GB/s
with `read` and 25.71 GB/s with `for_each`, including the same checksum.

The four-host batch and scan tables use Flywheel `0e3bea1`, io_uring
`64aeba9` (v0.3.0) and Mojo 1.3.0 (`421b1046`) on Linux. The transfer
controls and before-and-after experiments were run separately. See
[how to run the benchmarks](batches.md#reproduce-the-synthetic-cpu-benchmark)
and [where the bytes go](batch-storage.md). The [partial pass and
repeat tests](batch-prefixes.md) show how the first batch, storage
reads and complete job time change when only part of a shard is useful.

## Machines and controls

| Machine | CPU | Storage under the fixture | GPU |
| --- | --- | --- | --- |
| A | Threadripper PRO 9955WX | P510 NVMe, ext3 | RTX 5080 |
| B | Threadripper PRO 9955WX | Separate P510 NVMe, ext3 | RTX 5080 |
| Ryzen | Ryzen 9 5950X | 970 EVO NVMe, encrypted btrfs with compression | RTX 5090 |
| Ultra | Core Ultra 7 255H | 9100 PRO NVMe, ext4 | CPU only |

A was the development machine. The other three tested portability.
The machines were shared. No global cache drops or scheduler changes.
Cold trials requested eviction only for the private fixture after fsync.
The [detailed measurements](batch-measurements.md) include Linux
`read_bytes`, CPU time, memory, descriptor counts and latency. They
also explain a large placement effect on the hybrid CPU.

All rates below count useful bytes in decimal GB/s. The following
independent controls put them in context. Scan cells show the default
and fastest explicit method. The method codes are p for pread, u for
buffered io_uring, d for direct I/O and m for mapping. A numeral after
p gives the requested worker count.

| Control | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| Memory checksum | 42.38 | 42.32 | 26.71 | 15.52 |
| Memory copy | 17.01 | 17.01 | 11.47 | 9.53 |
| Registered host to GPU | 56.85 | 56.92 | 27.34 | — |
| Pageable host to GPU | 23.21 | 23.27 | 15.45 | — |
| CPU scan warm | 33.32 / 27.67 u | 31.80 / 26.66 u | 21.73 / 17.99 p4 | 18.11 / 15.99 m |
| CPU scan repeat | 42.74 / 42.92 m | 42.57 / 42.53 m | 26.92 / 27.08 m | 22.57 / 22.32 m |
| CPU scan cold | 10.80 / 10.94 d | 10.83 / 10.96 d | 3.59 / 3.59 d | 12.52 / 12.92 d |
| GPU scan warm | 23.89 / 24.09 p8 | 23.19 / 24.26 p8 | 17.07 / 19.72 p4 | — |
| GPU scan repeat | 24.71 / 25.04 p8 | 24.72 / 24.86 p8 | 21.07 / 21.35 p4 | — |
| GPU scan cold | 10.16 / 10.28 d | 10.80 / 10.93 d | 3.56 / 3.56 d | — |

Memory figures are medians of 11 passes over 256 MiB in a separate
one-thread probe. Each pass changed the source and checked the copy.
The machine can move more bytes when several cores work together.
The device control uses seven fresh processes per method, 32 copies of
64 MiB apiece with a final drain. Initial host allocation, registration and
synchronization took 5.16, 5.12 and 3.72 ms respectively. Reusing the
registration matters.

`FileWindows` scan rows use a 256 MiB file and 8 MiB windows. We rotated
methods for seven rounds. Each warm first pass used a fresh reader, then
three more scans reused it. Cold scans had their own readers. Setup,
including registration, is separate from the checksum through final drain.
These are application controls. A cold scan still has to compute its sum.
On hosts without an accelerator, omit the GPU and allocation commands.

For shorter files, queue startup can dominate the first cached pass.
The table shows **auto / mapped / buffered queue** on the CPU, also
with 8 MiB windows. We used nine trials through 64 MiB and seven above.
For a CPU scan without lookahead, the default can use a mapping
through 32 windows or 256 MiB, whichever is smaller. It samples the
start and middle. From 32 MiB it checks all pages and can populate
the mapping in parallel. On a partial cache hit it keeps the original
read method. On A the earlier `afb5f12` build reached 25.69 GB/s on
the first warm 256 MiB scan. The new build reached 33.32 GB/s.

| MiB | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| 16 | 24.32 / 25.49 / 7.08 | 25.48 / 25.21 / 3.91 | 19.86 / 17.72 / 5.80 | 14.62 / 14.64 / 5.64 |
| 32 | 28.84 / 21.49 / 12.51 | 29.96 / 20.47 / 11.02 | 20.86 / 16.88 / 8.65 | 15.22 / 14.06 / 8.01 |
| 64 | 29.40 / 19.36 / 17.52 | 29.08 / 18.96 / 16.07 | 19.86 / 16.22 / 11.60 | 16.45 / 16.08 / 9.06 |
| 128 | 32.43 / 18.98 / 24.25 | 32.99 / 15.53 / 23.75 | 21.76 / 13.61 / 13.86 | 17.93 / 14.07 / 11.91 |
| 256 | 33.32 / 18.24 / 27.67 | 31.80 / 15.80 / 26.66 | 21.73 / 13.29 / 17.69 | 18.11 / 15.99 / 15.46 |

```sh
pixi run --locked build-allocation
build/allocation registered 16777216 32
build/allocation pageable 16777216 32
pixi run --locked build-scan
build/scan build cpu 256 8 7
build/scan build gpu 256 8 7
```

## Four-host comparison

Each cell shows **default / fastest explicit BatchReader**. The letter
identifies the explicit method. **p** is pread, **u** is buffered io_uring,
**d** is direct I/O and **m** is a source mapping. Warm tests omit direct
I/O because it bypasses the cache. The default sometimes beats every
individual control through read-ahead or by changing methods. Differences
of a few percent can also come from noise.

The first column gives the layout, record count, maximum size in
**KiB**, records per batch and access order. The million
record row uses **128 bytes**. To repeat the first cold image row and
the warm callback run on the same host, use these commands.

```sh
pixi run --locked build-batches
build/batches build images 2048 65536 64 7 shuffle cold
build/batches build vision 4096 65536 64 17 shuffle warm --overlap
```

Each BatchReader method first had to return every byte and sample
boundary in the requested order. Timed runs checksum the full result.
The generator makes synthetic bytes. These figures exclude decoding,
parsing and training costs. Pass order varies to balance cache and
worker effects. Readers persist between passes unless releasing a
mapping is necessary for eviction.

### Warm cache, one read per batch

Medians of nine passes for the five shuffled rows from images 64 KiB
through sparse, seven for the others.

| Workload | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| loose 1024 4 32 seq | 4.82 / 5.12 p | 4.98 / 4.96 p | 1.50 / 1.52 p | 4.69 / 4.67 p |
| packed 1024 4 32 seq | 49.84 / 49.80 m | 49.20 / 49.77 m | 40.19 / 39.58 m | 33.48 / 32.02 m |
| loose 1024 128 32 seq | 11.24 / 9.35 u | 11.01 / 11.57 u | 11.63 / 11.60 p | 10.14 / 10.08 p |
| packed 1024 128 32 seq | 37.10 / 38.88 m | 36.71 / 39.90 m | 24.64 / 25.04 m | 21.51 / 21.77 m |
| images 4096 64 64 shuffle | 11.64 / 11.64 u | 10.58 / 10.37 u | 8.77 / 8.54 u | 7.81 / 7.77 p |
| vision 4096 64 64 shuffle | 16.98 / 16.90 m | 16.92 / 16.78 m | 16.76 / 16.09 m | 11.96 / 11.47 m |
| tokens 16384 4 128 shuffle | 12.22 / 12.11 m | 10.90 / 10.93 m | 10.97 / 11.02 m | 6.36 / 6.40 m |
| robot 8192 32 64 shuffle | 15.35 / 15.02 u | 14.13 / 14.97 u | 16.60 / 17.51 u | 9.93 / 9.63 p |
| sparse 4096 128 32 shuffle | 8.35 / 8.93 p | 8.96 / 9.57 p | 4.88 / 5.02 u | 3.39 / 3.22 p |
| tokens 16384 1 128 shuffle | 17.77 / 17.46 m | 18.25 / 18.31 m | 10.60 / 11.04 m | 10.69 / 10.58 m |
| images 4096 16 64 shuffle | 5.81 / 5.58 p | 5.59 / 4.79 u | 3.09 / 3.11 p | 4.94 / 4.78 p |
| packed 1048576 128B 256 shuffle | 2.26 / 2.26 m | 2.26 / 2.26 m | 2.05 / 2.04 m | 1.75 / 1.80 m |

### After eviction, one read per batch

Medians of seven passes. Sparse requests take 4 KiB out of every
128 KiB record. The robot layout interleaves three streams with overlapping
ranges and a small state table. Adjacent runs can merge only when both
their input and output are contiguous.

| Workload | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| images 2048 64 64 shuffle | 4.53 / 4.52 d | 4.71 / 4.62 d | 1.58 / 1.58 d | 4.55 / 4.46 d |
| vision 4096 64 64 shuffle | 5.03 / 5.03 d | 5.00 / 4.96 d | 2.06 / 2.07 u | 4.67 / 4.68 d |
| tokens 16384 4 128 shuffle | 1.73 / 1.52 u | 1.75 / 1.52 u | 1.51 / 1.17 m | 1.51 / 1.61 d |
| robot 8192 32 64 shuffle | 3.98 / 4.01 d | 4.00 / 4.01 d | 1.76 / 1.76 u | 3.65 / 3.63 d |
| sparse 4096 128 32 shuffle | 0.66 / 0.65 d | 0.62 / 0.63 d | 0.31 / 0.31 d | 0.76 / 0.72 d |
| images 2048 64 64 seq | 4.71 / 4.72 d | 4.70 / 4.64 d | 1.89 / 1.91 u | 2.70 / 2.22 d |
| vision 4096 64 64 seq | 5.21 / 5.22 d | 5.16 / 5.17 d | 3.41 / 3.49 u | 5.48 / 6.93 d |
| packed 4096 128 64 seq | 7.65 / 7.75 d | 7.35 / 7.37 d | 3.32 / 3.33 m | 6.84 / 6.64 d |
| tokens 16384 8 64 stride | 1.84 / 1.30 u | 1.81 / 1.30 u | 1.72 / 1.43 m | 1.55 / 1.45 d |
| loose 4096 4 64 shuffle | 1.07 / 0.92 u | 1.06 / 0.93 d | 0.37 / 0.35 d | 1.04 / 1.05 d |
| packed 4096 4 64 shuffle | 1.27 / 1.23 d | 1.20 / 1.21 d | 1.37 / 1.19 m | 1.57 / 1.91 d |
| tokens 16384 1 128 shuffle | 1.44 / 0.90 u | 1.47 / 0.91 u | 1.02 / 1.09 m | 1.37 / 0.91 u |
| packed 8192 4 256 seq | 5.84 / 5.81 d | 5.82 / 5.85 d | 2.92 / 2.93 p | 5.97 / 6.16 d |

### Reading ahead through a callback

The two sequential rows are cold, seven passes. The shuffled rows are
warm, nine passes for loose images and tokens and 17 for indexed images
and robot data. Each callback uses the same checksum as the read loop.

| Workload | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: |
| packed 4096 128 64 seq | 9.26 / 9.18 d | 9.04 / 9.11 d | 3.47 / 3.43 u | 12.13 / 11.80 d |
| vision 4096 64 64 seq | 6.13 / 6.13 d | 6.19 / 6.19 d | 3.36 / 3.47 u | 10.54 / 10.43 d |
| images 4096 64 64 shuffle | 15.47 / 14.74 u | 15.48 / 14.60 u | 9.99 / 9.96 u | 7.61 / 7.82 p |
| tokens 65536 2 128 shuffle | 7.85 / 7.90 m | 7.84 / 7.87 m | 8.12 / 8.09 m | 5.00 / 5.15 m |
| vision 4096 64 64 shuffle | 25.71 / 26.88 u | 25.15 / 25.24 u | 22.64 / 22.19 u | 12.04 / 12.08 m |
| robot 8192 32 64 shuffle | 26.05 / 26.75 u | 27.36 / 26.79 u | 19.61 / 16.22 u | 9.85 / 9.84 p |

### Longer repeats

We repeated selected cases in fresh processes. On B the warm image
callback used the queue at both nine and 19 passes. Its earlier
nine-pass run on `afb5f12` ended on pread at 9.17 GB/s, against
12.16 GB/s with the buffered queue. The bounded comparison now gives
the queue longer to settle if early measurements are close.
The median alone can hide a slow startup or a poor choice in one
process. See the [repeated comparisons](batch-measurements.md#warm-method-selection).

| Workload | Passes | A | B | Ryzen | Ultra |
| --- | ---: | ---: | ---: | ---: | ---: |
| sparse 4096 128 32 shuffle warm | 41 | 8.73 / 9.10 p | 8.72 / 9.15 p | 4.42 / 4.92 u | 3.45 / 3.41 p |
| loose 1024 128 32 seq warm | 29 | 11.38 / 11.36 p | 11.37 / 11.29 p | 13.09 / 13.10 u | 9.94 / 9.96 p |
| tokens 16384 1 128 shuffle warm | 29 | 18.08 / 17.90 m | 17.94 / 18.19 m | 11.90 / 11.84 m | 10.77 / 10.74 m |
| images 4096 64 64 shuffle overlap warm | 19 | 15.16 / 15.59 u | 15.32 / 15.54 u | 10.18 / 10.21 u | 7.84 / 7.80 p |
| robot 8192 32 64 shuffle overlap warm | 19 | 25.39 / 25.30 u | 20.18 / 25.29 u | 19.33 / 20.02 u | 9.88 / 9.79 p |
| robot 8192 32 64 shuffle cold | 15 | 4.05 / 4.04 d | 3.98 / 3.98 d | 1.60 / 1.61 u | 3.70 / 3.68 d |

## Separating the reader from the layout

In a separate earlier run on A, we repeated the FileWindows probe. It opened
1,024 separate files or one packed file and summed the same bytes. After
discarding trial zero, the median times were 11.18 vs 1.83 ms at 4 KiB and
51.42 vs 8.59 ms at 128 KiB. Packing helped by 6.12× and 5.98× in that
reproduction. The older 16.5× and 8.1× observations were machine-specific.
The probe summed independent views without packing each group.

Below, **all** methods produce a contiguous result and checksum it on A.
The standard file control opens and reads synchronously. The window
columns use `FileWindows.view_at` with the current default or forced
mapping and copy the requested bytes into scratch. Raw uses io_uring's
`PositionedReader.read_many_into_at` on one shard. A dash means a
control wasn't run, for example when it would repeatedly reload whole
windows for sparse accesses. Sizes are KiB. Where order is ambiguous,
4 KiB fixed rows use sequential access warm and shuffled access cold.

| Workload | auto | sync | windows | mapped | raw | pread | uring | direct | mmap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| loose 4 warm | 4.82 | 5.14 | 1.44 | 1.78 | – | 5.12 | 4.23 | – | 2.09 |
| packed 4 warm | 49.84 | 13.28 | 14.29 | 20.91 | 16.06 | 27.94 | 3.32 | – | 49.80 |
| loose 128 warm | 11.24 | 11.20 | 4.48 | 8.46 | – | 9.21 | 9.35 | – | 7.65 |
| packed 128 warm | 37.10 | 11.60 | 17.33 | 10.97 | 11.29 | 12.25 | 10.96 | – | 38.88 |
| images 64 warm | 11.64 | 8.90 | – | – | – | 9.03 | 11.64 | – | 6.13 |
| vision 64 warm | 16.98 | 10.62 | – | 10.03 | 9.83 | 9.66 | 13.35 | – | 16.90 |
| tokens 4 warm | 12.22 | 5.97 | – | 10.00 | 6.68 | 6.63 | 5.92 | – | 12.11 |
| images 64 cold | 4.53 | 0.67 | – | – | – | 0.67 | 1.45 | 4.52 | 0.64 |
| vision 64 cold | 5.03 | 0.80 | – | 1.45 | 3.73 | 0.80 | 1.86 | 5.03 | 1.46 |
| tokens 4 cold | 1.73 | 0.28 | – | 0.93 | 1.55 | 0.28 | 1.52 | 1.05 | 0.94 |
| robot 32 cold | 3.98 | 0.59 | – | – | – | 0.60 | 1.88 | 4.01 | 0.99 |
| sparse 128 cold | 0.66 | 0.13 | – | 0.04 | 0.57 | 0.13 | 0.57 | 0.65 | 0.04 |
| packed 128 cold | 7.65 | 3.01 | 10.71 | 2.82 | 5.17 | 3.03 | 3.01 | 7.75 | 3.06 |
| tokens 8 cold | 1.84 | 0.23 | – | 0.82 | 1.31 | 0.23 | 1.30 | 1.06 | 0.82 |
| loose 4 cold | 1.07 | 0.16 | – | – | – | 0.16 | 0.92 | 0.92 | 0.15 |
| packed 4 cold | 1.27 | 0.24 | – | 0.90 | 1.24 | 0.25 | 1.22 | 1.23 | 0.90 |

The warm 4 KiB loose result illustrates the limit of reuse when all
1,024 files pass through 64 descriptors once per pass. On A, a separate
metadata loop averaged 400 / 64 / 124 ns per open / size check / close.
On Ryzen the corresponding times were 1,384 / 302 / 511 ns.
Even with no storage reads, every miss still needs a descriptor.
Use an indexed layout when you can choose how to store many small
records. A [fresh process](batch-measurements.md#a-reader-in-a-new-process)
can also pay to expand the OS descriptor table.

## Where the default trails an explicit method

- **Small shards.** On Ryzen, explicit mapping finished the 1 KiB
  token shuffle in 11.52 ms against 12.37 ms for auto. It delivered
  the first batch in 9.83 ms against 1.03 ms. In contrast, the full
  4 KiB fixed shuffle reached 1.37 GB/s with auto and 1.19 GB/s
  mapped. The [prefix tests](batch-prefixes.md) give the storage
  cost of stopping early and of replaying the same requests.
- **Warm callbacks.** At nine passes on A the robot callback ended on
  pread at 11.44 GB/s against 24.22 GB/s with a queue. At 17 and
  19 passes in separate processes it selected the queue. On B the
  19-pass result trailed even though both used the same method.
  [Fresh launches](batch-measurements.md#warm-method-selection)
  help separate selection errors from variation within one method.
- **Warm GPU scans.** On Ryzen the first 256 MiB scan used six pread
  workers at 17.07 GB/s against 19.72 GB/s with four. Rescans were
  closer at 21.07 and 21.35 GB/s. When we
  [matched the preceding scan](batch-measurements.md#warm-gpu-scans),
  the four-worker advantage fell below 2%.
- **Long contiguous runs.** `FileWindows` can submit another window
  before the previous read has completed. Batch lookahead overlaps one
  next group with the consumer. The CPU reader can hint larger areas of a dense
  shuffle. It only returns the ranges in the supplied list. Prefer
  the scan interface for a plain byte stream.
- **Hybrid CPU and shared hosts.** Comparing unpaired medians can give a
  large apparent lead to either of two readers using the same method.
  [The affinity checks](batch-measurements.md#processor-placement) separate
  core placement from method choice. Flywheel does not pin the caller.
- **Changes of workload.** Cache sampling and a single bounded comparison
  cannot predict every change in record size, order, consumer cost or
  cache pressure. Inspect `method()`, `stats()` and `fallback_reason()`.
  Use an explicit method for a known access pattern after checking the
  actual filesystem and first-batch cost.

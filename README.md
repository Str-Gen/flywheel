# Flywheel

Read stable regular files into a Mojo pipeline. Flywheel supports Linux x86-64
and AArch64 and macOS on Apple silicon. It uses Mojo 1.3, MAX 26.8, and the OS
interfaces directly. There is no dependency on a capture format or a vendor SDK.

```sh
git clone https://github.com/Str-Gen/flywheel.git
cd flywheel
pixi run --locked build
pixi run --locked test
pixi run --locked test-package
pixi run --locked test-gpu
# Also require Linux io_uring and a filesystem supporting O_DIRECT.
pixi run --locked test-gpu --uring --direct
pixi run --locked bench /path/to/file gpu auto 8 5
```

Include the `src` directory with `mojo build -I`, or use the `build` directory
after precompiling with the same compiler. CPU consumers can build with `--target-accelerator=none`. The accelerator binding checks the
MAX target table before instantiating a GPU context.

## Stream selected ranges from Linux

The [optional positioned feed](integrations/positioned/README.md) connects
`io_uring.PositionedReader` to Flywheel on Linux x86-64. It fills caller-owned
`HostWindow` slots and delivers the requested ranges in order. A slot can
be refilled as soon as its upload completes. The file stays open and its
cursor stays in place. The normal Flywheel package has no new dependency.

## Read windows on a CPU

```mojo
from flywheel import FileWindows

def main() raises:
    var src = FileWindows("input.bin", window_bytes=8 << 20, lookahead=64)
    var pos = 0
    while pos < src.size:
        src.select(pos)
        var span = src.view(pos)
        var count = src.limit - pos
        print("offset", pos, "first byte", span[0], "size", count)
        pos += count
```

The nominal interval is `[pos, src.limit)`. A staged view can extend past
that limit by up to `lookahead` bytes so a parser can finish a record and
resume at the actual next offset. For mappings the whole remainder is
available. Use `select(pos, minimum=n)` to borrow a known contiguous range.
Oversized ranges get a temporary private mapping instead of an unbounded
allocation. Keep the file stable while any window is in use.

Use `FileWindows(path, readers=4)` to split large `pread` windows between
workers. This also applies when `auto` falls back to positioned reads. The
default is one reader. The limit is 256, with at least 512 KiB per parallel
task. All tasks complete before the window is published or an error is
reported. Mappings, ring requests and `read_into` are unaffected. Start
with one reader on a shared filesystem.

`src.read_into(offset, Span(buffer))` fills an existing mutable byte span
without moving the selected window or the file cursor. Direct reads into
caller-owned storage require 4096-byte alignment of address, offset and count.
Use windows for arbitrary tails.

If a parser discovers it only needs sparse ranges, `src.use_mapping()`
switches to a mapping of the same open file. It drains pending work,
releases staged buffers, clears direct I/O if necessary and reattaches the
device using its default policy. Discard old views before calling it.
The next `select` can start at any byte offset.

Call `src.prepare_next()` after enqueuing device work and before waiting on
it to overlap the next positioned read with the current transfer or kernel.
This is a blocking host call. It uses only the idle staging slot. A seek
discards unused lookahead, and a failed read is retried when selected.
Mappings and rings already have separate read-ahead policies. The
`stream` loop calls `prepare_next` after the consumer queues each window.
It drains the attached stream before returning, including when a consumer
raises. Keep any asynchronous copy destination alive until then.

## Consume bytes on an accelerator

```mojo
from flywheel import DeviceConsumer, FileWindows
from max.gpu.host import DeviceContext, DeviceBuffer

struct Counter(DeviceConsumer):
    var n: Int

    def __init__(out self):
        self.n = 0

    def consume(mut self, ctx: DeviceContext[], offset: Int,
                data: DeviceBuffer[DType.uint8]) raises:
        # Enqueue a kernel on ctx here. This example only counts bytes.
        self.n += len(data)

def main() raises:
    var ctx = DeviceContext()
    var src = FileWindows("input.bin")
    src.attach(ctx)
    var counter = Counter()
    src.stream(counter)
    print(counter.n, src.method, src.transfer_kind())
```

[The checksum example](examples/throughput.mojo) reads every byte in a
SIMD CPU loop or a GPU kernel and reduces it modulo 2³². It reports context
and file setup separately. The first device run can include kernel loading.

For parsers that need host metadata, call `prefetch(pos)` to start the
transfer, inspect `view(pos)` on the CPU, and call `enqueue(pos, count)`
for a device view. Enqueue all uses on the attached context **before**
changing windows. Treat the result as read-only and never retain it past
the next selection or destruction of the source. Call `synchronize()`
before consuming asynchronous results. `stream` handles these boundaries.

## Transport choices

| Method | Behavior |
| --- | --- |
| `auto` | Use a mapping when attached to a unified accelerator before the first read. Otherwise try io_uring and fall back to positioned reads. |
| `uring` | Require Linux io_uring. Submit a bounded batch into the next slot while the current slot is consumed. |
| `direct` | Require io_uring and request `O_DIRECT`. Use page-aligned window sizes. Filesystem behavior varies. |
| `pread` | Cursor-independent synchronous reads, including macOS. |
| `mmap` | Private file mapping, with pages faulted on demand. |

Staged access uses two reusable page-aligned slots, one for small files.
A ring holds at most 32 disjoint reads. Early returns drain pending operations
before dropping storage. Explicit modes surface errors. Check `src.method`
for the selected transport. Application policies may choose different defaults.

The accelerator path uses shared pages when addressability is confirmed,
pinned host staging on discrete devices, or a regular copy when registration
is unavailable. A shared physical memory pool alone does not establish that
a pointer is accessible to both processors. `transfer_kind()` reports the
normal path. Rare oversized mappings use an ordinary copy. On discrete
hardware `attach(ctx, share=True)` requests direct kernel access to registered
host memory for experiments on capable devices.

Linux direct I/O controls page-cache behavior. With a discrete GPU the data
still passes through host memory. No storage-to-VRAM peer DMA is assumed.
The ring code adapts the positioned-read logic in the sibling Mojo
`io_uring` project. See [NOTICE](NOTICE) and [LICENSE](LICENSE).

## Reproduce the throughput test

From this package directory, use Python 3.9 or newer to generate a temporary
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
filesystem, the GPU checksum of 2,147,484,631 bytes was `3226356160` on
every run. These are medians of five measurements per mode with 8 MiB
windows, using the Linux command above on 2026-12-18.

| Transport | Transfer | Warm GB/s | After eviction hint GB/s |
| --- | --- | ---: | ---: |
| `mmap` | Pageable | 13.53 | 3.06 |
| `uring` | Pinned | 12.52 | 3.19 |
| `direct` | Pinned | 3.08 | 3.11 |
| `pread` | Pinned | 9.02 | 3.00 |

These are full-read rates for this machine. A parser that skips payload
pages can favor a different transport. Measure with the intended file size
and cache state before choosing an explicit mode.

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

## Moving buffers between two GPUs

`DeviceLink[dtype]` transfers typed MAX buffers between two existing
contexts. A call completes the work already on both streams, copies the
data and waits for both consumers. Use one exclusive caller until it
returns. No kernel here dereferences a remote device pointer.

```mojo
from flywheel import DeviceLink
from max.gpu.host import DeviceContext

def main() raises:
    var a = DeviceContext(0)
    var b = DeviceContext(1)
    var link = DeviceLink[.float32](a, b, method="auto")
    var x = a.enqueue_create_buffer[.float32](9)
    var y = b.enqueue_create_buffer[.float32](7)
    var receive_a = a.enqueue_create_buffer[.float32](7)
    var receive_b = b.enqueue_create_buffer[.float32](9)
    x.enqueue_fill(2)
    y.enqueue_fill(3)
    link.exchange(x, y, receive_a, receive_b)
    # receive_a contains seven threes and receive_b contains nine twos.
    link.send(receive_b, x)
```

- `send(src, dst)` accepts either direction. `exchange(send_a, send_b,
  receive_a, receive_b)` sends each source to the opposite device. Lengths
  must match in each direction. Empty and offset views are allowed.
- Use buffers allocated by the exact contexts passed at construction.
  Separate contexts on a single device are supported for explicit staged
  tests. Every receive range must be disjoint from all other ranges,
  including through external aliases. The link rejects detectable overlaps
  and wrong owners before starting either copy. A runtime transfer failure
  can leave partial data in a destination. The link still attempts every
  stream fence. It returns the first enqueue error or, if all submissions
  succeeded, the first completion error.
- `auto` chooses MAX device copies when both peers report access and uses
  pinned host memory otherwise. `peer` requires bidirectional capability.
  `uses_peer()` identifies the selected policy. Measure link counters
  separately to verify the route on a machine.
- `staged` uses reusable pinned windows. The default `window_bytes` is
  16 MiB per direction, rounded down to an element boundary. Each active
  direction grows on demand. `staged_bytes()` returns the retained payload
  capacity. A one-way call uses one window. Both directions can progress
  together during a two-way call. `DeviceLink[dtype](link)` shares the two
  contexts and starts with empty staging buffers.
- With at least 2 MiB in the window and in the larger message, the link
  tries to create an upload stream per device. Three slots share the same
  window. The link targets three to six chunks, one per MiB rounded
  up within that range. A chunk cannot exceed 2 MiB or one third of
  the window, so a transfer can take more steps. A download must finish
  before the corresponding upload starts.
  The upload must finish before that slot can be overwritten. Per-slot MAX
  events allow other slots to progress. A call still drains all four streams.
  Set `overlap=False` for two streams and a single slot. The link also uses
  this path if the additional streams or events cannot be created. A failed
  transfer is never retried automatically.
- `staging_slots()` reports retained capacity per active direction. Zero
  means no staging memory, one means ordinary staging and three means
  large messages can overlap. A subsequent small message uses a single
  slot and leaves the extra resources available. Reuse the link across
  calls with the same contexts to amortize registration.

Run `pixi run --locked test-link` and `pixi run --locked test-link-package`
on a single GPU. On a two-device system also run both tasks with `1 peer`
and `1 staged` after the task name. The arguments select the second GPU
ordinal and the transfer policy. Source and package tests exercise byte,
integer and FP32 payloads, unequal sizes, short final chunks, allocation
reuse, adjacent views and rejection before mutation. Append
`--require-overlap` after `0 staged` or `1 staged` to require the
multi-slot path. Both tests also exercise `overlap=False`.

## Fixed-size host staging

`HostWindow[dtype](ctx, count)` allocates a positive number of elements.
It owns a private page-aligned mapping and keeps it registered with MAX.
If registration fails, it asks MAX for a host buffer. `registered()` is
true for a registered mapping. The fallback can draw from a larger
runtime pool. Both paths support explicit host-to-device and
device-to-host transfers.

```mojo
from flywheel import HostWindow
from max.gpu.host import DeviceContext

def main() raises:
    var ctx = DeviceContext()
    var host = HostWindow[.uint32](ctx, 4099)
    var gpu = ctx.enqueue_create_buffer[.uint32](len(host))
    var values = host.span()
    for i in range(len(values)):
        values[i] = UInt32(i)
    try:
        ctx.enqueue_copy(gpu, values.unsafe_ptr())
    finally:
        ctx.synchronize()
        _ = host^
```

The span borrows its owner and follows the owner's mutability. Initialize
all elements before reading them. The pointer escape in a MAX copy puts
the caller in charge of the asynchronous lifetime. Keep the owner alive,
then synchronize **every** stream using the address before reusing or
dropping the window, including on errors. Pass the pointer as a host
operand only. A device may use a different virtual address for the same
pages. `DeviceLink` manages these joins internally.

### Fresh-process allocation measurements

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
process, including the runtime.

| Size | Method | Allocation ms | Peak MiB | H2D GB/s | D2H GB/s |
|---|---|---:|---:|---:|---:|
| 4 KiB | Registered | 0.097 ± 0.005 | 206.62 ± 0.42 | 2.45 ± 0.04 | 2.51 ± 0.17 |
| 4 KiB | MAX host buffer | 528.99 ± 4.61 | 1516.71 ± 0.46 | 2.48 ± 0.05 | 2.60 ± 0.02 |
| 4 KiB | Pageable | 0.014 ± 0.001 | 206.54 ± 0.68 | 2.31 ± 0.05 | 0.75 ± 0.01 |
| 16 MiB | Registered | 4.90 ± 0.30 | 222.22 ± 0.66 | 24.99 ± 0.73 | 28.57 ± 0.06 |
| 16 MiB | MAX host buffer | 528.54 ± 6.19 | 1516.56 ± 0.65 | 26.04 ± 1.34 | 28.55 ± 0.06 |
| 16 MiB | Pageable | 0.016 ± 0.001 | 222.46 ± 0.22 | 21.51 ± 0.23 | 13.73 ± 0.16 |

These first-allocation costs depend on the allocator, backend and driver.
Already warmed processes may reuse an existing pool. Budget for page
rounding and any runtime allocation in addition to the logical payload.

The same test on one H200 SXM, driver 580.178.04, with the same software
and repetition counts gave the following results. All requested private
registrations succeeded.

| Size | Method | Allocation ms | Peak MiB | H2D GB/s | D2H GB/s |
|---|---|---:|---:|---:|---:|
| 4 KiB | Registered | 0.111 ± 0.894 | 136.50 ± 0.85 | 1.74 ± 0.06 | 1.91 ± 0.08 |
| 4 KiB | MAX host buffer | 403.19 ± 5.26 | 1447.25 ± 0.85 | 1.64 ± 0.06 | 1.77 ± 0.08 |
| 4 KiB | Pageable | 0.018 ± 0.005 | 136.50 ± 0.85 | 1.78 ± 0.12 | 0.48 ± 0.01 |
| 16 MiB | Registered | 4.50 ± 0.24 | 154.00 ± 0.94 | 55.23 ± 0.08 | 54.57 ± 0.16 |
| 16 MiB | MAX host buffer | 405.60 ± 14.71 | 1447.25 ± 0.94 | 55.19 ± 0.08 | 54.59 ± 0.14 |
| 16 MiB | Pageable | 0.020 ± 0.003 | 152.25 ± 0.94 | 17.44 ± 0.27 | 16.50 ± 0.49 |

### Two-device fallback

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

### Short transfers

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

### Earlier registration measurements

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

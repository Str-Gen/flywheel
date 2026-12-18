# Flywheel

Read stable regular files into a Mojo pipeline. Flywheel supports Linux x86-64
and AArch64 and macOS on Apple silicon. It uses Mojo 1.3, MAX 26.8, and the OS
interfaces directly. There is no dependency on a capture format or a vendor SDK.

```sh
cd packages/flywheel
pixi run --locked build
pixi run --locked test
pixi run --locked test-package
pixi run --locked test-gpu
# Also require Linux io_uring and a filesystem supporting O_DIRECT.
pixi run --locked test-gpu --uring --direct
pixi run --locked bench /path/to/file gpu auto 8 5
```

Include the `src` directory with `mojo build -I`, or use the `build` directory
after precompiling with the same compiler. The source and Pixi environment
here can be moved out of the parent project together. CPU consumers can
build with `--target-accelerator=none`. The accelerator binding checks the
MAX target table before instantiating a GPU context.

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
```

This benchmark splits one file on window boundaries. Each worker owns a
descriptor, a pair of staging slots, a device context and a byte-sum
reduction. Trial zero warms each path. The reported rate counts file
bytes once, using the elapsed time until all device workers have joined.
Compare the combined checksum with the CPU mmap benchmark and the single
device result. The test includes file reads, copies and the checksum.
An attached discrete GPU with pinned slots still reads through host RAM.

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
  can leave partial data in a destination.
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

Run `pixi run --locked test-link` and `pixi run --locked test-link-package`
on a single GPU. On a two-device system also run both tasks with `1 peer`
and `1 staged` after the task name. The arguments select the second GPU
ordinal and the transfer policy. Source and package tests exercise byte,
integer and FP32 payloads, unequal sizes, short final chunks, allocation
reuse, adjacent views and rejection before mutation.

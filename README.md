# Flywheel

**Read batches of files, indexed samples or large sequential windows in Mojo.**

Give Flywheel a list of files and request whole files or byte ranges in
any order. Each batch arrives as one contiguous view on the CPU or GPU.
For a sequential scan, open one file and consume a window at a time.

## When should I use it?

| You want to... | Use |
| --- | --- |
| Pack files or ranges in request order | [`BatchReader`](#read-a-batch) |
| Stream a sequence of batches to a GPU | [`BatchFeed`](#feed-batches-to-a-gpu) |
| Scan or parse a file that is large or doesn't fit in memory | `FileWindows` |
| Inspect a header or footer | [`src.view_at(offset, count)`](#read-an-exact-range) |
| Keep bytes while reading another window | `src.read_into(offset, Span(buffer))` |
| Feed a file to a GPU kernel | `FileWindows` with `for_each` |
| Allocate one reusable host buffer for GPU copies | `HostWindow` |
| Move buffers between two GPUs, even without peer access | `DeviceLink` |

**When to use something simpler**

- For one small file, try `open(path, "r")` and a normal read.
- For pipes, sockets or files that change while you read them, use another reader.
  Flywheel needs a regular file that stays the same.
- For writes, use another library. Flywheel only reads files.

Flywheel gives you bytes. Parsing and decompression are up to you.

## Install

You need Linux on x86-64 or AArch64, Mojo 1.3 and MAX 26.8. macOS is
[not supported yet](#what-about-macos).

Create a [Pixi](https://pixi.sh) project with the Modular and modular-community
channels, then add the package:

```sh
pixi init my-project -c https://conda.modular.com/max -c https://repo.prefix.dev/modular-community -c conda-forge
cd my-project
pixi add mojo mojo-flywheel
```

The package is named `mojo-flywheel` and the import is `flywheel`. Pixi installs
`mojo-io-uring` with it.

To use the source instead, clone it and add it to your include path:

```sh
git clone --recurse-submodules https://github.com/Str-Gen/flywheel.git
mojo run -I flywheel/src -I flywheel/deps/io_uring app.mojo
```

Flywheel requires [`io_uring` 0.3.0](https://github.com/Str-Gen/io_uring/releases/tag/v0.3.0)
or a compatible 0.3.x release. The recursive clone includes 0.3.0. If you
already have `mojo-io-uring` installed, omit `-I flywheel/deps/io_uring`.

If your program only uses the CPU, add `--target-accelerator=none`.

To try any example below from the Flywheel checkout, save it as `app.mojo`,
put a file of at least eight bytes named `input.bin` beside it, and run `pixi run --locked app app.mojo`.

## Read a batch

Move a list of paths into one reader. A file's index in that list is its
ID for the reader's lifetime. Each call accepts a fresh batch of requests.
Use `Sample(id)` for a whole file or `Sample(id, offset, count)` for bytes
from an index. This example uses the same fixture twice.

```mojo
from flywheel import BatchReader, Sample

def main() raises:
    var files = BatchReader(["input.bin", "input.bin"])
    var batch = files.read([Sample(1, 0, 4), Sample(0, 2, 2)])
    var kept = List(batch[0])
    print("packed bytes:", len(batch.bytes))
    var next_batch = files.read([Sample(0, 0, 4)])
    print("same header:", kept[0] == next_batch[0][0])
```

`batch[i]` borrows request i. `batch.bytes` is their concatenation and
`batch.samples[i]` records the file, source offset, start in the batch
and count. A contiguous CPU batch can borrow the file mapping directly.
Use the bytes before changing the reader. Copy only what you need to
retain. The default limit is 8 MiB and 4,096 samples per call.
For a complete example that mixes whole files with indexed reads, try
`pixi run --locked app examples/batches.mojo README.md pixi.toml`.
[Whole files and read-ahead](examples/batches.mojo) · [Limits and errors](docs/batches.md)

### Process groups on the CPU

When several groups are available, use `for_each`. This example visits
two samples, then the remaining one. Each callback borrows its batch
until it returns. A queued reader starts the next group before calling
your function. Pass another span of requests when you have more.

```mojo
from flywheel import Batch, BatchReader, Sample

def main() raises:
    var reader = BatchReader(["input.bin"])
    var requests = [Sample(0, 4, 2), Sample(0, 0, 3), Sample(0, 4, 2)]
    var total = 0

    def consume(batch: Batch[_]) raises {mut total}:
        total += len(batch.bytes)

    reader.for_each(requests, 2, consume)
    print("grouped bytes:", total)
```

### Feed batches to a GPU

Pass a device context first to deliver the batches there. This callback keeps a device copy of the first eight bytes.
Replace the copy with kernels on the supplied context in a training loop.

```mojo
from flywheel import BatchReader, DeviceBatch, Sample
from max.gpu.host import DeviceContext

def main() raises:
    var ctx = DeviceContext()
    var reader = BatchReader(["input.bin"], batch_bytes=8)
    var result = ctx.enqueue_create_buffer[.uint8](8)

    def consume(
        device: DeviceContext[], batch: DeviceBatch[_]
    ) raises {imm result}:
        device.enqueue_copy(result, batch.bytes)

    reader.for_each(ctx, [Sample(0, 0, 4), Sample(0, 4, 4)], 2, consume)
    with result.map_to_host() as values:
        print("first GPU byte:", Int(values[0]))
```

`batch.bytes` is a single packed buffer, and `batch[i]` is the slice for
request i. Use them only on that stream inside the callback. `for_each` waits once at the end.

The first call sets up two upload slots and the reader keeps them for later
calls on the same context. To serve several GPUs, create a
`BatchFeed(ctx, reader)` per device and pass the same reader to each with
disjoint requests. Prefer one call for the whole epoch, since every call waits
for the GPU before it returns. See
[device delivery](docs/batches.md#device-delivery) for incremental batches.

## Read a file on the CPU

```mojo
from flywheel import FileWindows

def main() raises:
    var src = FileWindows("input.bin")
    var total = 0
    while case .some(window) = src.next_window():
        for byte in window.body():
            total += Int(byte)
    print("sum of all bytes:", total)
```

`next_window` returns the windows in file order, then `None`. Each window has:

- `offset`, where it starts in the file
- `body()`, its bytes, and `len(window)`, how many there are
- `bytes`, the same bytes followed by any `lookahead` you asked for

Windows are 8 MiB unless you pass `window_bytes`. With `mmap`, one window
covers the whole file.

Use `src.tell()` to get the offset where the next window begins. At EOF
it equals `src.size()`. Call `src.seek(0)` to scan again.

### Read an exact range

Use `view_at(offset, count)` to borrow exactly that many bytes, even across
a window boundary. This reads the last four bytes without advancing the scan.

```mojo
from flywheel import FileWindows

def main() raises:
    var src = FileWindows("input.bin")
    if src.size() < 4:
        raise Error("Expected a four-byte footer")
    var footer = src.view_at(src.size() - 4, 4)
    print("first footer byte:", Int(footer[0]))
    print("next offset:", src.tell())
```

A borrowed span lasts until the next call that mutates `src`. To keep the
footer while scanning, allocate `var footer = List[Byte](length=4, fill=0)`
and call `src.read_into(src.size() - 4, Span(footer))` instead.

### Records that cross a window boundary

If you can process a record in pieces, keep a running value outside the loop.
Records can then be any length. This example finds the longest line:

```mojo
from flywheel import FileWindows

def main() raises:
    var src = FileWindows("input.bin")
    var longest = 0
    var current = 0                      # carried into the next window
    while case .some(window) = src.next_window():
        for byte in window.body():
            if byte == 10:
                longest = max(longest, current)
                current = 0
            else:
                current += 1
    longest = max(longest, current)      # the last line may lack a newline
    print("longest line:", longest)
```

If you need a whole record at once, ask for `lookahead` bytes. Finish the
last record there, then use `seek` to start the next window right after it.
This example does that for lines of up to 64 KiB:

```mojo
from flywheel import FileWindows

def main() raises:
    var src = FileWindows("input.bin", lookahead=64 << 10)
    var lines = 0
    while case .some(window) = src.next_window():
        var data = window.bytes          # includes the lookahead
        var i = 0
        while i < len(window):           # a line starts in this window
            while i < len(data) and data[i] != 10:
                i += 1
            if i < len(data):
                i += 1                   # include the newline
            elif window.offset + i < src.size():
                raise Error("Line is longer than the lookahead")
            lines += 1
        src.seek(window.offset + i)
    print("lines:", lines)
```

To inspect several offsets in one window, use `select(pos)` and `view(pos)`. See
[FileWindows in detail](docs/file-windows.md#choosing-windows-yourself).

## Send a file to a GPU

Pass `for_each` a function that queues work for one window. It delivers every
byte once, in order, and waits for the device before returning. This program
converts a file to uppercase on the GPU and copies the result back:

```mojo
from flywheel import DeviceWindow, FileWindows
from max.gpu import global_idx
from max.gpu.host import DeviceContext
from std.math import ceildiv

comptime BLOCK = 256

def upper(
    src: ImmPointer[Byte, ImmUntrackedOrigin],
    dst: MutPointer[Byte, MutUntrackedOrigin],
    count: UInt32,
):
    var i = global_idx.x
    if i < Int(count):
        var c = src.unsafe_offset(i)[]
        dst.unsafe_offset(i)[] = c - 32 if 97 <= c <= 122 else c

def main() raises:
    var ctx = DeviceContext()
    var src = FileWindows("input.bin")
    var output = ctx.enqueue_create_buffer[.uint8](src.window_bytes())
    var result = List[Byte](length=src.size(), fill=0)

    def convert(
        ctx: DeviceContext[], window: DeviceWindow
    ) raises {imm output, mut result}:
        var n = len(window)              # the last window can be shorter
        ctx.enqueue_function[upper](
            window.bytes, output, UInt32(n),
            grid_dim=ceildiv(n, BLOCK), block_dim=BLOCK,
        )
        ctx.enqueue_copy(
            Span(result)[window.offset : window.offset + n],
            output.create_sub_buffer[.uint8](0, n),
        )

    src.for_each(ctx, convert)           # result is complete after this

    var total = 0
    for byte in result:
        total += Int(byte)
    print("uppercase bytes:", total)
```

- `for_each` never delivers more than `window_bytes()` bytes at once, so use
  that to size buffers. This isn't true for `next_window` with `mmap`, which
  returns the whole file.
- Keep the `[]` in `DeviceContext[]`. Without it, the function doesn't match
  the type `for_each` expects.
- The list in braces after `raises` names every outside variable the function
  uses: `mut` for the ones it changes, `imm` for the rest.
- **You rarely need `ctx.synchronize()` inside the function.** Work on `ctx`
  runs in order, so every window here can reuse `output`. Synchronize only if
  the CPU needs a window's result before the next window. It is allowed, but
  doing it for every window stops reading and GPU work from overlapping.
- Anything the queued work uses, such as `result`, must stay alive until
  `for_each` returns.

`for_each` attaches the GPU for you. A long scan of pinned windows can
upload the next window while the GPU processes this one. Call
`attach(ctx, overlap=False)` first to keep everything on one stream.
`src.overlaps()` reports whether the last scan used a second stream.

If the work has its own reusable state, put it in a struct that implements
`DeviceConsumer`. It has one method, `consume(mut self, ctx, window)`,
with the same argument types as `convert`. Then call
`src.stream(ctx, consumer)`, which attaches the GPU like `for_each`. [The checksum example](examples/throughput.mojo) does
this.

Neither call includes lookahead. If records can cross windows, use `select`,
`view` and `enqueue` yourself, as described in
[device transfers](docs/file-windows.md#device-transfers).

## Three rules to remember

1. **Borrowed bytes last until you next change the reader.** The buffers are
   reused, so `read`, `submit`, `next_window`, `select`, `seek`, `enqueue` and
   similar calls end the borrow. Using stale data gives the compile error
   `use of invalidated interior reference`. Copy what you need to keep.
2. **Device data lasts until your function returns.** Queue all work on the
   `ctx` you were given and don't keep `window.bytes` or `batch.bytes`. The compiler does not catch
   this one.
3. **Don't modify the file while it is open.**

## Choose how the file is read

Start with the default, `auto`. Print `src.method()` to see what it chose. To
pick one yourself, use `FileWindows(path, method=.mmap)`. For a name from the
command line, import `ReadMethod` from `flywheel` and use
`method=ReadMethod.parse(name)`.

| Method | Try it when | Works on |
| --- | --- | --- |
| `auto` | You have no reason to choose | Everywhere |
| `mmap` | You skip around the file, or it is already cached | Everywhere |
| `pread` | You want simple, predictable reads | Everywhere |
| `uring` | You want read-ahead and require io_uring | Linux |
| `direct` | You read once from a fast disk, or the file is larger than memory | Linux, if the filesystem supports it |

No method is fastest everywhere. In
[our measurements](docs/benchmarks.md) the order changed with the state of
the page cache, so test with your own files.

### Do I need io_uring?

**Your system doesn't.** Compiling needs the `io_uring` package,
but a program runs without kernel support unless you ask for `uring` or
`direct`.

- On Linux, `FileWindows` in `auto` mode can map a CPU scan, use direct
  I/O for cold aligned windows or overlap buffered reads with io_uring.
  It can use `pread` without ring support or to prepare large cached
  windows in parallel for a GPU. A GPU that shares memory with
  the CPU can use a mapping when attached before the first read.
  [How the choice works](docs/file-windows.md#automatic-selection)
- `BatchReader` starts with positioned reads and can change methods between
  batches. Linux choices depend on cache residency, order, alignment and
  measured delivery time. Check `reader.method()` after a read, and
  `reader.fallback_reason()` for a failed automatic selection.
  [Batch method selection](docs/batch-policy.md) · [Limits](docs/batches.md#limits)
- `uring` and `direct` raise an error instead of falling back. They need
  Linux 5.6 or newer.

The optional [positioned feed](integrations/positioned/README.md) uses the same
package to send a list of chosen file ranges to a GPU on Linux.

### What about macOS?

Flywheel is built for Linux. Support for Apple silicon is on the roadmap. Until
then CI checks that the code compiles for it, but nobody has run it there.

macOS has no io_uring, so `uring` and `direct` raise an error, and `auto` uses
`pread`, or `mmap` with a GPU that shares memory with the CPU. With `pread`,
Flywheel doesn't load the next window in the background.

## Reuse a host buffer for GPU copies

`HostWindow` allocates only the pinned memory you ask for, when the driver
allows it. In [our tests](docs/benchmarks.md#fresh-process-allocation-measurements)
that avoided a first-allocation cost of 0.4 to 0.5 seconds with the regular
MAX host buffer.

```mojo
from flywheel import HostWindow
from max.gpu.host import DeviceContext

def main() raises:
    var ctx = DeviceContext()
    var host = HostWindow[.uint32](ctx, 4096)
    var gpu = ctx.enqueue_create_buffer[.uint32](len(host))
    var values = host.span()
    for i in range(len(values)):
        values[i] = UInt32(i)
    var copy = host^.upload(ctx, gpu)    # host can't be used from here
    host = copy^.wait()                  # until the copy is done

    host = host^.download(ctx, gpu).wait()
    print("last value:", host.span()[len(host) - 1])
```

Copies run in the background, and `upload` and `download` take the window
until `wait` gives it back. Using the window too early, or forgetting to
`wait`, is a compile error. Borrow a fresh `span()` after the copy or
after replacing the window. An earlier span is invalid even if you
assign the result to the same variable.

- Use the context that owns the device buffer, even if another context
  targets the same GPU. The device buffer must have the same length as
  the window. To copy only the first `n` elements of both, pass `count=n`.
- `wait` finishes all work queued on that context, not only the copy.
- Calls that can raise an error don't compile between the copy and `wait`,
  because an error would skip the `wait`. Handle it there with `try`, or call
  `wait` first.
- If `upload`, `download` or `wait` raises an error, the window is gone. Make
  a new one.
- The memory starts uninitialized. If registration fails, `HostWindow` uses a
  MAX host buffer and `registered()` returns false.

To queue several copies yourself, use `ctx.enqueue_copy(gpu, host.span())`
or `ctx.enqueue_copy(host.span(), gpu)`. The device buffer sets the copy
length, so the host span must be at least that long. These calls borrow the
window only during submission. Keep it alive and synchronize every stream
that uses it before reusing or dropping it, even after an error.

## Move buffers between two GPUs

`DeviceLink` copies directly between devices when both support it, and goes
through pinned host memory otherwise. Calls return when the data has arrived.

```mojo
from flywheel import DeviceLink
from max.gpu.host import DeviceContext

def main() raises:
    var a = DeviceContext(0)
    var b = DeviceContext(1)
    var link = DeviceLink[.float32](a, b)

    var x = a.enqueue_create_buffer[.float32](9)
    var y = b.enqueue_create_buffer[.float32](7)
    x.enqueue_fill(2)
    y.enqueue_fill(3)

    var from_b = a.enqueue_create_buffer[.float32](7)
    var from_a = b.enqueue_create_buffer[.float32](9)
    link.exchange(x, y, from_b, from_a)  # both directions
    link.send(x, from_a)                 # or just one
```

Create the buffers with the same contexts you gave the link, keep source and
destination ranges separate, and don't use either context from elsewhere
during a call. Keep the link around, since reusing it saves setup.
[DeviceLink in detail](docs/device-link.md) covers errors, memory use and
tuning.

## API at a glance

**`BatchReader(paths^, *, method=.auto, batch_bytes=8 << 20, max_samples=4096, max_open=64, depth=128)`**

Use a `List[String]` for paths. Pass a list or span of `Sample(file)` or
`Sample(file, offset, count)` requests. Each returned `Batch` borrows both
its `bytes` and its `samples` from the reader. Each `SampleInfo` has the
original `file` and `offset`, the packed `start` and the byte `count`.

| Member | What it does |
| --- | --- |
| `read(requests)` | Load one ordered batch. Use `batch[i]` for the bytes of request i |
| `for_each(requests, batch_size, body)` | Call `body(batch)` with each group, including a short tail |
| `for_each(ctx, requests, batch_size, body)` | Deliver each group to a GPU with `body(ctx, batch)` and wait at the end |
| `submit(requests)`, `current()` | Start the next batch, then borrow the previous result again |
| `finish()`, `cancel()` | Wait for the submission and publish or discard it |
| `method()`, `fallback_reason()`, `batch_bytes()` | Inspect read policy and slot capacity |
| `stats()` | Get `BatchStats` with opens, reads, logical bytes, peak pending requests, hints, mapped copies and borrowed bytes |

**`BatchFeed(ctx, reader, *, slots=2, share=False, overlap=True)`**

The callback receives `(ctx, batch)`. Declare them as `DeviceContext[]` and
`DeviceBatch[_]`. Like a `Batch`, a `DeviceBatch` has `bytes`, `samples`,
`len()` and `batch[i]`, but its bytes are a `DeviceBuffer[.uint8]`.

| Member | What it does |
| --- | --- |
| `for_each(reader, requests, batch_size, body)` | Deliver groups to the device and drain |
| `send(reader, requests, body)` | Queue one batch and return after the callback |
| `prepare(reader, requests)`, `consume(body)` | Split host preparation from device delivery. Pass `following=next_group` to `prepare` for optional whole-file read-ahead |
| `synchronize()` | Wait for queued device work |
| `cancel()` | Discard the prepared batch without waiting for the device |
| `overlaps()`, `transfer_kind(slot=0)` | Inspect the upload stream and registration policy |

**`FileWindows(path, *, method=.auto, window_bytes=8 << 20, lookahead=0, readers=1)`**

| Member | What it does |
| --- | --- |
| `next_window()` | Load the next window, or return `None` at the end of the file |
| `seek(pos)` | Set where `next_window` continues |
| `tell()` | Get the offset of the next sequential read |
| `size()`, `window_bytes()`, `method()` | File size, configured window size, read method in use |
| `readers()` | Current worker limit for `pread` windows, zero with other methods |
| `fallback_reason()` | Inspect an automatic selection failure, if any |
| `limit()` | Where the selected window ends |
| `select(pos, minimum=1)` | Load the window containing `pos`, with at least `minimum` bytes from there |
| `view(pos)` | Borrow the loaded bytes from `pos` as an `ImmSpan[Byte]`, including lookahead |
| `view_at(offset, count)` | Borrow exactly this range without changing `tell()` |
| `read_into(offset, span)` | Fill your own buffer without changing the window |
| `use_mapping()` | Switch to `mmap` for sparse access |
| `for_each(ctx, body)` | Call `body(ctx, window)` for every window |
| `attach(ctx, *, share=False, overlap=True)` | Connect a GPU |
| `stream(ctx, consumer)` | Do the same with a `DeviceConsumer` struct |
| `prefetch(pos)` | Select a window and start uploading it when it is pinned |
| `enqueue(pos, count)` | Get part of the current window as a device buffer |
| `prepare_next()` | Read the next window now, for `pread` |
| `synchronize()` | Wait for queued device work |
| `transfer_kind()` | How bytes reach the GPU, as a `TransferKind` |
| `overlaps()` | Whether the last device scan used a separate upload stream |

**`Window`**: `offset`, `bytes`, `body()`, `len()`

**`DeviceWindow`**: `offset`, `bytes` (a `DeviceBuffer[.uint8]` without lookahead), `len()`

**`HostWindow[dtype](ctx, count)`**: `span()`, `len()`, `registered()`,
`upload(ctx, dst, count=None)`, `download(ctx, src, count=None)`. The last two
return a `HostCopy`, whose only method is `wait()`.

**`DeviceLink[dtype](a, b, *, method=.auto, window_bytes=16 << 20, overlap=True)`**:
`send(src, dst)`, `exchange(send_a, send_b, receive_a, receive_b)`,
`fresh()`, `uses_peer()`, `staged_bytes()`, `staging_slots()`

**`ReadMethod`**: `.auto`, `.mmap`, `.pread`, `.uring`, `.direct`

**`LinkMethod`**: `.auto`, `.peer`, `.staged`

**`TransferKind`**: `.host`, `.shared`, `.pinned`, `.pageable`

All three print as the plain name, such as `mmap`. `ReadMethod` and
`LinkMethod` also have `parse(name)`.

## More documentation

- [Ordered batches](docs/batches.md) covers ownership, limits,
  multi-device input and benchmark commands.
- [Automatic batch selection](docs/batch-policy.md) explains what the
  reader observes and when it changes methods.
- [Batch measurements](docs/batch-results.md) compare auto with explicit
  methods on four hosts, including latency and storage traffic.
- [Where the bytes go](docs/batch-storage.md) describes copies, queue
  lifetimes, registrations and peak storage.
- [FileWindows in detail](docs/file-windows.md): read-ahead, parallel readers,
  alignment and device transfers
- [DeviceLink in detail](docs/device-link.md): transfer rules and staging
- [Benchmarks](docs/benchmarks.md): results and how to reproduce them
- [Positioned feed](integrations/positioned/README.md): stream selected ranges

## Develop

With [pixi](https://pixi.sh) installed, run these from the repository root:

```sh
pixi run --locked test            # CPU tests
pixi run --locked test-batches    # requests, bounds, callbacks and cancellation
pixi run --locked test-reads      # wait failure injection, needs io_uring
pixi run --locked test-package    # window and batch tests on the compiled package
pixi run --locked test-gpu        # needs a GPU
pixi run --locked test-batch-feed # uploads, early exits and two feeds
pixi run --locked test-batch-feed-package
pixi run --locked test-link       # DeviceLink, needs a GPU
pixi run --locked test-readme     # every example above, needs a GPU
pixi run --locked test-compile-fail  # misuse the compiler must reject
pixi run --locked check-docs      # public Mojo docstrings and signatures
pixi run --locked check-macos     # compile for Apple silicon, without running
pixi run --locked -e packaging conda-build  # build and test the Conda package
pixi run --locked bench /path/to/file gpu
```

Add `--uring --direct` to `test` or `test-gpu` to require those methods on
Linux. For the batch tests, pass `uring direct`. Append `share` to the
batch feed tests to require shared host pages.
`pixi run --locked build` writes Flywheel and `io_uring` to `build/` as
compiled packages. Use both with `-I build` and the same compiler version.

The Conda build checks [modular-community](https://prefix.dev/channels/modular-community)
for the pinned `mojo-io-uring` build. If missing, it builds the same release
from the submodule.

## License

See [LICENSE](LICENSE) and [NOTICE](NOTICE).

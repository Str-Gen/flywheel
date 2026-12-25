# Flywheel

**Process large files in Mojo one window at a time, on the CPU or a GPU.**

Flywheel reads a file into a small, reused set of buffers. Your code handles
one window, and with read-ahead the next can load while it works. The same
source can upload each window to a GPU, so you don't have to write the
staging and synchronization yourself.

## When should I use it?

| You want to... | Use |
| --- | --- |
| Scan or parse a file that is large or doesn't fit in memory | `FileWindows` |
| Feed a file to a GPU kernel | `FileWindows` with `attach` and `stream` |
| Allocate one reusable host buffer for GPU copies | `HostWindow` |
| Move buffers between two GPUs, even without peer access | `DeviceLink` |

**You probably don't need it if:**

- the file is small. `open(path, "r")` and a normal read are simpler.
- the input is a pipe or socket, or the file changes while you read it.
  Flywheel needs a regular file that stays the same.
- you want to write files. Flywheel only reads them.

Flywheel gives you bytes. Parsing and decompression are up to you.

## Install

You need Mojo 1.3 and MAX 26.8, on Linux (x86-64 or AArch64) or macOS on
Apple silicon. Clone the source and add it to your include path:

```sh
git clone https://github.com/Str-Gen/flywheel.git
mojo run -I flywheel/src app.mojo
```

If your program only uses the CPU, add `--target-accelerator=none`.

## Read a file on the CPU

```mojo
from flywheel import FileWindows

def main() raises:
    var src = FileWindows("input.bin")
    var total = 0
    var pos = 0
    while pos < src.size:
        src.select(pos)                  # load the window containing pos
        var count = src.limit - pos      # bytes left in this window
        for byte in src.view(pos)[:count]:
            total += Int(byte)
        pos += count
    print("sum of all bytes:", total)
```

Windows are 8 MiB unless you pass `window_bytes`.

### Records that cross a window boundary

Ask for `lookahead` bytes. `view` then continues past `limit`, so you can
finish the last record and start the next window right after it. This
example counts lines of up to 64 KiB:

```mojo
from flywheel import FileWindows

def main() raises:
    var src = FileWindows("input.bin", lookahead=64 << 10)
    var lines = 0
    var pos = 0
    while pos < src.size:
        src.select(pos)
        var data = src.view(pos)
        var count = src.limit - pos
        var i = 0
        while i < count:                 # a line starts in this window
            while i < len(data) and data[i] != 10:
                i += 1
            if i == len(data) and pos + i < src.size:
                raise Error("Line is longer than the lookahead")
            lines += 1
            i += 1                       # skip the newline
        pos += i
    print("lines:", lines)
```

## Send a file to a GPU

Write a consumer, attach a device and call `stream`. It delivers every byte
once, in order, and waits for the device before returning.

```mojo
from flywheel import DeviceConsumer, FileWindows
from max.gpu.host import DeviceBuffer, DeviceContext

struct Counter(DeviceConsumer):
    var bytes: Int

    def __init__(out self):
        self.bytes = 0

    def consume(mut self, ctx: DeviceContext[], offset: Int,
                data: DeviceBuffer[DType.uint8]) raises:
        # Enqueue your kernel on ctx here, with data as its input.
        self.bytes += len(data)

def main() raises:
    var ctx = DeviceContext()
    var src = FileWindows("input.bin")
    src.attach(ctx)
    var counter = Counter()
    src.stream(counter)
    print(counter.bytes, "bytes via", src.method, src.transfer_kind())
```

See [the checksum example](examples/throughput.mojo) for a real kernel.
`stream` does not include lookahead. If records can cross windows, use
`select`, `view` and `enqueue` yourself, as described in
[device transfers](docs/file-windows.md#device-transfers).

## Three rules to remember

1. **A view lasts until the next `select`.** The buffers are reused, so an old
   span can silently show bytes from a different window. Copy what you need
   to keep. The compiler does not catch this.
2. **Device data has the same limit.** Inside `consume`, queue all work on the
   `ctx` you were given and don't keep `data` after returning.
3. **Don't modify the file while it is open.**

## Choose how the file is read

Start with the default, `auto`. Print `src.method` to see what it chose. To
pick one yourself, use `FileWindows(path, method=.mmap)`. For a name from the
command line, use `method=ReadMethod.parse(name)`.

| Method | Try it when | Works on |
| --- | --- | --- |
| `auto` | You have no reason to choose | Everywhere |
| `mmap` | You skip around the file, or it is already cached | Everywhere |
| `pread` | You want simple, predictable reads | Everywhere |
| `uring` | You want read-ahead and require io_uring | Linux |
| `direct` | You want to request `O_DIRECT` reads | Linux, if the filesystem supports it |

No method is fastest everywhere. In
[our measurements](docs/benchmarks.md) the order changed with the state of
the page cache, so test with your own files.

### Do I need io_uring?

**No, and there is nothing to install.** Flywheel includes the small amount
of code it needs to talk to the Linux kernel directly.

- `auto` tries io_uring and falls back to `pread` if it isn't available.
  Containers often block it. On a GPU that shares memory with the CPU, `auto`
  uses `mmap` instead when you attach before the first read.
- `uring` and `direct` raise an error instead of falling back. They need
  Linux 5.6 or newer.
- macOS never uses it.

The separate [`io_uring` package](https://github.com/Str-Gen/io_uring) is only
needed for the optional [positioned feed](integrations/positioned/README.md),
which sends a list of chosen file ranges to a GPU on Linux x86-64.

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
    try:
        ctx.enqueue_copy(gpu, values.unsafe_ptr())
    finally:
        ctx.synchronize()                # finish the copy first
        _ = host^                        # then release the memory
```

The memory starts uninitialized. Copies are asynchronous, so synchronize
every stream that uses the buffer before you reuse or drop it, even after an
error. Only use its pointer as the host side of a copy. If registration
fails, `HostWindow` uses a MAX host buffer and `registered()` returns false.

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

**`FileWindows(path, *, method=.auto, window_bytes=8 << 20, lookahead=0, readers=1)`**

| Member | What it does |
| --- | --- |
| `size`, `limit`, `method` | File size, end of the current window, read method in use. Treat as read-only. |
| `select(pos, minimum=1)` | Load the window containing `pos`, with at least `minimum` bytes from there |
| `view(pos)` | Borrow the loaded bytes from `pos`, including lookahead |
| `read_into(offset, span)` | Fill your own buffer without changing the window |
| `use_mapping()` | Switch to `mmap` for sparse access |
| `attach(ctx)` | Connect a GPU |
| `stream(consumer)` | Send the whole file through a `DeviceConsumer` |
| `prefetch(pos)` | Select a window and start uploading it when it is pinned |
| `enqueue(pos, count)` | Get part of the current window as a device buffer |
| `prepare_next()` | Read the next window now, for `pread` |
| `synchronize()` | Wait for queued device work |
| `transfer_kind()` | How bytes reach the GPU, as a `TransferKind` |

**`HostWindow[dtype](ctx, count)`**: `span()`, `len()`, `registered()`

**`DeviceLink[dtype](a, b, *, method=.auto, window_bytes=16 << 20, overlap=True)`**:
`send(src, dst)`, `exchange(send_a, send_b, receive_a, receive_b)`,
`uses_peer()`, `staged_bytes()`, `staging_slots()`

**`ReadMethod`**: `.auto`, `.mmap`, `.pread`, `.uring`, `.direct`

**`LinkMethod`**: `.auto`, `.peer`, `.staged`

**`TransferKind`**: `.host`, `.shared`, `.pinned`, `.pageable`

All three print as the plain name, such as `mmap`. `ReadMethod` and
`LinkMethod` also have `parse(name)`.

## More documentation

- [FileWindows in detail](docs/file-windows.md): read-ahead, parallel readers,
  alignment and device transfers
- [DeviceLink in detail](docs/device-link.md): transfer rules and staging
- [Benchmarks](docs/benchmarks.md): results and how to reproduce them
- [Positioned feed](integrations/positioned/README.md): stream selected ranges

## Develop

With [pixi](https://pixi.sh) installed, run these from the repository root:

```sh
pixi run --locked test            # CPU tests
pixi run --locked test-package    # the same tests on the compiled package
pixi run --locked test-gpu        # needs a GPU
pixi run --locked test-link       # DeviceLink, needs a GPU
pixi run --locked bench /path/to/file gpu
```

Add `--uring --direct` to `test` or `test-gpu` to require those methods on
Linux. `pixi run --locked build` writes the compiled package to `build/`. Use
it with `-I build` and the same compiler version.

## License

See [LICENSE](LICENSE) and [NOTICE](NOTICE). The io_uring code is adapted from
[Str-Gen/io_uring](https://github.com/Str-Gen/io_uring).

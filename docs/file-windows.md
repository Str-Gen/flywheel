# FileWindows in detail

Start with the [README](../README.md) for complete examples. This page
covers the behavior you may need when tuning or writing a parser.

## Choose a read

Open a stable regular file with `var src = FileWindows(path)`. All offsets and
lengths are in bytes. Use `src.method()` to inspect the active read method.

| Call | Result | Effect on `tell()` |
| --- | --- | --- |
| `src.next_window()` | Borrowed window or `None` at EOF | Advances by the body length on success |
| `src.seek(pos)` | Sets the next sequential offset without reading | Sets it to `pos` |
| `src.view_at(offset, count)` | Exactly `count` borrowed bytes | Unchanged |
| `src.read_into(offset, Span(buffer))` | Fills caller-owned storage | Unchanged |
| `src.select(pos)` then `src.view(pos)` | Borrowed bytes through the lookahead | Unchanged |
| `src.for_each(ctx, body)` | Sends the entire file from offset zero to a GPU | Unchanged |

`view_at` and `read_into` raise if the range extends past EOF. A zero-byte
range is valid at any offset from zero through `size()`. A nonempty
`view_at` selects a window and may map a range that exceeds the lookahead.
`read_into` preserves the selection. Use it when you need two ranges at once.

## Automatic selection

On Linux, `auto` samples the first page with `mincore` when the file and
window are at least 1 MiB, the window is page aligned and lookahead is
zero. A cold page favors direct I/O. Otherwise multiple windows use
buffered io_uring when available. A single window needs no read-ahead
and can use `pread`. The probe does not read the file. If the preferred
method fails, inspect `fallback_reason()` and `method()`.

For CPU scans without lookahead, `next_window()` from offset zero can
map a file that fits in one window. For multiple windows, auto considers
a mapping up to the smaller of 32 windows or 256 MiB on the first scan
and on rescans. It samples the start and middle for cached data.

At 32 MiB and above, a multi-window file must also pass a residency check
over the entire mapping. Up to eight runtime workers check disjoint
ranges. With at least four workers, each can ask Linux to install page
table entries for a range it just found resident. This adds work before
the first window and avoids faults during the scan. The cache can change
after a check. If residency is unavailable or any page is missing, the
reader keeps its staging slots. A successful switch releases them and
returns the rest of the file as one window.

Mappings use virtual address space and can make every accessed file
page resident. Keep the file stable. Truncating a live mapping can fault
the process. Require `.pread` or `.uring` for fixed staging boundaries.
Attach a device before scanning to select its transfer policy up front.

If a file fits in one window and is at most 8 MiB, the default can use
the same mapping policy for a discrete GPU. Registering the host pages
can take longer than the single copy. `attach(ctx, share=True)` still
requests shared access.

On Linux, attaching a discrete GPU before the first read can switch a
multi-window file from buffered io_uring to parallel `pread`. With windows
of at least 1 MiB and no lookahead, Flywheel checks up to 256 pages at
the start and another 256 near the middle. If both are cached, the default
can use half the smaller of the runtime worker count and the physical
core count, rounded down. It needs at least two workers, caps the count
at six and gives each at least 512 KiB. This also applies when the
ring is unavailable. Use `method=.pread, readers=1` to stay single-threaded.
Check `src.method()` and `src.readers()` after attaching.

## Windows and lookahead

A staged source reads fixed windows into two reusable page-aligned slots,
or one slot if the file fits in a single window. Windows start at multiples
of `window_bytes`. With `mmap`, one window covers the whole file.

`next_window()` returns an `Optional[Window]`:

| `Window` member | Type | Meaning |
| --- | --- | --- |
| `offset` | `Int` | File offset of the first byte |
| `body()` | `ImmSpan[Byte]` | The window, without lookahead |
| `len(window)` | `Int` | Length of `body()` |
| `bytes` | `ImmSpan[Byte]` | `body()` plus up to `lookahead` bytes |

`tell()` reports where the next call to `next_window()` starts.
`seek(pos)` sets where the next call continues and reads nothing. `pos` can
be anything from 0 through `size()`, and other values raise an error. After
seeking into the middle of a fixed window, the next one is shorter and ends
at the usual place. `seek(0)` starts over. If a read fails, `next_window`
raises and the next call tries the same window again.

## Choosing windows yourself

`select(pos)` loads the window containing `pos`. It covers
`[pos, src.limit())`. `view(pos)` returns an `ImmSpan[Byte]` that starts at
`pos` and can extend past `limit()` by up to `lookahead` bytes. For only the
window, use `src.view(pos)[:src.limit() - pos]`.

Staged sources need a `select` before the first `view`, which otherwise
raises an error. A mapping can be viewed immediately.

If a record needs a known number of contiguous bytes, call
`select(pos, minimum=n)`. A range too large for the window gets a temporary
private mapping instead of an unbounded allocation.

`select` leaves the sequential cursor in place. If that cursor falls
inside a temporary mapping, `next_window()` can return the remainder
of that selection in one body, even when it exceeds `window_bytes()`.
Device callbacks still respect the configured width.

## How long bytes stay valid

A span from `view`, `view_at` or `next_window` borrows from the source.
Any method taking `mut self` ends that borrow, even if the bytes stay in
place. For example, finish using a span before calling `seek`, `view_at`
or `enqueue`. The compiler rejects later uses. If the window is still
selected, call `view` again to borrow the bytes without another read.

## Reading ahead

- **io_uring:** the next window starts loading automatically. When you move to
  it, the one after it starts before Flywheel waits, so a disk that is slower
  than your code always has work queued. Early returns wait for running reads
  before their storage is released.
- **pread:** call `prepare_next()` after queuing device work and before
  waiting on it. The call blocks the host while it fills the idle slot. A
  failed read is retried when that window is selected.
- **mmap:** the OS decides. `prepare_next()` has no effect.

At most 32 MiB is in flight. The rest of a larger window loads when you select
it. Prefer windows of 8 MiB or less for cached files, so that both slots fit in
the CPU's L3 cache. On [our machine](benchmarks.md) 32 MiB windows halved the
speed.

Seeking to another window discards unused lookahead. `stream` calls
`prepare_next()` for you.

`FileWindows(path, readers=4)` splits large `pread` windows between workers,
including when `auto` falls back to `pread`. The CPU default is 1 and the
limit is 256, with at least 512 KiB per parallel task. Mappings, ring requests and
`read_into` are unaffected. Start with one reader on a shared filesystem.

## Reading into your own buffer

`src.read_into(offset, Span(buffer))` fills the entire span. It leaves the
selected window alone, and any lookahead is completed and kept. With `direct`,
any range works, but one whose address, offset and length are all multiples of
4096 avoids a copy.

## Switching to a mapping

If a parser finds that it only needs sparse ranges, `src.use_mapping()`
switches the same open file to `mmap`. It drains pending work, releases the
staging slots, clears direct I/O and reattaches the device with its default
policy.

## Device transfers

For parsers that need host metadata, call `prefetch(pos)` to start the
transfer, inspect `view(pos)` on the CPU, then call `enqueue(pos, count)` for
a device view. Treat that view as read-only and queue all its uses on the
attached context before selecting another window. Call `view` again if you
need the host bytes after `enqueue`.

The MAX buffer cannot express a borrow of the source. Keep the source
alive through submission, including the last use of a shared view. Finish
the loop with `src.synchronize()` before reading asynchronous results.
If `enqueue` itself is the last use of `src`, Mojo can destroy it before
the next kernel is queued. A call to `ctx.synchronize()` alone does not
keep `src` alive.

`for_each(ctx, body)` and `stream(ctx, consumer)` do all of this for a whole file,
at most `window_bytes()` at a time, even with `mmap`. The callback receives
`(ctx: DeviceContext[], window: DeviceWindow)`, with the file position in
`window.offset` and the device buffer in `window.bytes`.
When a file fits in one window and is at most 8 MiB, the first
scan keeps its upload for repeat scans. This retains one file's worth
of device memory until the selection changes, the device is reattached
or the source is dropped. Shared pages need no upload. An explicit
`prefetch` can cache a larger pinned staging window.

On a discrete GPU a scan of at least eight full pinned windows can
overlap the next upload with the current callback's kernels. It reserves
two device buffers of `window_bytes()` each for that scan. The callback
gets a read-only view on its own context. Queue all uses there and never
retain the input buffer. Calls stay in order, including a partial tail.

Call `attach(ctx, overlap=False)` to use only your stream. Short scans,
shared or pageable inputs, temporary mappings, cached uploads and
outstanding manual transfers also use one stream. If Flywheel cannot
reserve the second stream, buffers or events, it uses the one-stream
path. Check `fallback_reason()` for the first setup error and `overlaps()`
for what the last scan on this attachment used.

The host can reuse a pinned staging slot after the copy completes.
A device buffer waits for its last consumer. At most one earlier
callback's work can still be running at the next callback, even when
a mapping stays selected. For copies up to 64 KiB, a wait of at least
32 µs for device reuse moves the copy wait ahead of the callback.
This lets the previous kernel hide the copy without putting another
wait on the consumer stream. For shared pages the release event follows
the consumer. Without an event the reader waits for the stream between
windows. Both paths preserve the first error and drain queued work.

`for_each` attaches `ctx` with the default policy if nothing is attached, and
the source stays attached. After `attach(ctx, share=True)` it keeps sharing.
It raises an error if a different context is attached.

`transfer_kind()` reports the normal path as a `TransferKind`:

| Value | Meaning |
| --- | --- |
| `.host` | No device attached |
| `.shared` | The device reads the host pages directly |
| `.pinned` | Copied from registered host memory |
| `.pageable` | Ordinary copy, as with mappings on a discrete GPU |

Oversized temporary mappings always use an ordinary copy. A shared physical
memory pool alone does not establish that both processors can use the same
pointer, so sharing is only used when addressability is confirmed. On
discrete hardware, `attach(ctx, share=True)` requests direct kernel access to
registered host memory for experiments.

Linux direct I/O controls page-cache behavior. With a discrete GPU the data
still passes through host memory. No storage-to-VRAM peer DMA is assumed.

### Terminal failures

A refused or short read reports an error on completion. If waiting itself
fails twice, the reader stops issuing requests on that queue. Drop the
reader and reopen. A queue that cannot drain at destruction may retain its
loans and file handles permanently to protect outstanding writes.

A kernel write into arbitrary caller storage in `read_into` cannot be
quarantined. Flywheel aborts if it cannot confirm completion after retrying
the wait.

A device callback can enqueue a copy into a host span. Keep that
destination live and untouched until `stream` or `for_each` returns,
including on an error path. These calls drain the callback's stream
before returning, even when a read or a callback fails. This applies to
`BatchFeed.for_each` as well. If a final wait fails, Flywheel retries
it once. A successful retry preserves the earlier error. If it cannot
confirm completion, it aborts before the caller can reuse live memory.

Flywheel also aborts if a final device drain fails before registered
pages or a pending host copy would be freed. Ordinary I/O errors,
callback errors and cancellation do not require this.

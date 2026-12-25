# FileWindows in detail

Start with the [README](../README.md) for complete examples. This page
covers the behavior you may need when tuning or writing a parser.

## Windows and lookahead

A staged source reads fixed windows into two reusable page-aligned slots,
or one slot if the file fits in a single window. `select(pos)` chooses the
window containing `pos`. It covers `[pos, src.limit)`, and `view(pos)` can
extend past `limit` by up to `lookahead` bytes. With `mmap`, `limit` is the
end of the file and the whole remainder is available.

Staged sources need a `select` before the first `view`, which otherwise
raises an error. A mapping can be viewed immediately.

If a record needs a known number of contiguous bytes, call
`select(pos, minimum=n)`. A range too large for the window gets a temporary
private mapping instead of an unbounded allocation.

## Reading ahead

- **io_uring:** the next window is submitted automatically, as at most 32
  disjoint reads. Early returns drain pending operations before their
  storage is released.
- **pread:** call `prepare_next()` after queuing device work and before
  waiting on it. The call blocks the host while it fills the idle slot. A
  failed read is retried when that window is selected.
- **mmap:** the OS decides. `prepare_next()` has no effect.

Seeking to another window discards unused lookahead. `stream` calls
`prepare_next()` for you.

`FileWindows(path, readers=4)` splits large `pread` windows between workers,
including when `auto` falls back to `pread`. The default is 1 and the limit
is 256, with at least 512 KiB per parallel task. Mappings, ring requests and
`read_into` are unaffected. Start with one reader on a shared filesystem.

## Reading into your own buffer

`src.read_into(offset, Span(buffer))` fills the entire span. It leaves the
selected window and the file cursor alone, and any lookahead is completed
and kept. With `direct`, the address, offset and length must all be multiples
of 4096. Use windows for unaligned tails.

## Switching to a mapping

If a parser finds that it only needs sparse ranges, `src.use_mapping()`
switches the same open file to `mmap`. It drains pending work, releases the
staging slots, clears direct I/O and reattaches the device with its default
policy. Discard old views first.

## Device transfers

For parsers that need host metadata, call `prefetch(pos)` to start the
transfer, inspect `view(pos)` on the CPU, then call `enqueue(pos, count)` for
a device view. Treat that view as read-only and queue all its uses on the
attached context before selecting another window. Call `synchronize()` before
reading asynchronous results.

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

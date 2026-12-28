# Ordered batches

Use one `BatchReader(paths^)` per independent reading thread. Keep the
regular files stable for its lifetime. A catalogue costs one owned path
per file. Shuffle, shard or join your own index and pass one batch of
`Sample` descriptors at a time. No epoch plan is retained. The position in
this list identifies even identical requests. Empty files and empty
ranges through EOF each produce one entry.

`read(requests)` returns a borrowed batch. It reuses one host allocation.
For overlap, call `submit(next_requests)` **before** borrowing `current()`.
Process that batch while the ring works, then call `finish()` to advance.
This adds at most one more host slot. A synchronous method finishes the
reads in submit. A ring may need progress during submit when a batch
exceeds the queue or file limit. `cancel()` waits for outstanding work
and discards the next batch. It preserves the previous completed one.
Dropping the reader also discards pending work. There is no background
worker owned by Flywheel.

All mutating calls invalidate previous borrows, including metadata and
slices. Retain bytes with `List(batch[i])`. A failed read publishes
nothing. After a normal error you can request another batch. An error
while draining can surface on submit, finish or cancel. Reopen after
a terminal wait failure. See [terminal failures](file-windows.md#terminal-failures).

## Limits

- `max_bytes` defaults to 8 MiB per slot, up to 1 GiB. Even one oversized
  sample raises. Split it explicitly or use FileWindows. No padding
  appears between samples. Reads go to disjoint final positions. Adjacent
  ranges with adjacent output merge without reading gaps.
- `max_samples` defaults to 4,096 per slot, up to 1,048,576. The boundary
  list grows on demand and retains its capacity. Each entry holds four
  integers. There is no payload reorder buffer.
- `max_open` defaults to 64 cached files. On Linux the reader caps it
  at half the process soft descriptor limit, with a minimum of one.
  Allow room for the ring itself and other users of descriptors. An open
  failure raises with file identity. Eviction waits for pending uses.
- `depth` defaults to 32, up to 1,024. It bounds pending requests and
  kernel pieces. The queue retains a reference to both file and host
  storage per outstanding request. Unaligned direct reads can add one
  128 KiB bounce block per queue slot plus alignment in io_uring 0.3.0.
  They can read extra blocks and copy bytes into the destination.
- `method=.auto` starts with synchronous positioned reads. Require a path
  with `.pread`, `.uring` or `.direct`. Use FileWindows for `.mmap`.
  Inspect `method()` and `stats()`. The counters include attempted reads,
  including failed and discarded requests. They count logical bytes,
  independent of physical storage and cache hits.

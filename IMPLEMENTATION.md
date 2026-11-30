# Implementation notes

`nifpga-fast-fifo-recv` is a Python extension implemented in Rust with PyO3.
It moves NI FPGA U64 FIFO acquisition into a native worker thread, so Python
can process earlier data while the worker continues reading. The worker does
not call Python or acquire the GIL during acquisition.

There are two output paths:

| Reader | Native destination | Python consumption |
| --- | --- | --- |
| `NifpgaFastFifoRecv` | Crossbeam channel of `Vec<u64>` chunks | `get_data*()` drains and combines chunks |
| `NifpgaFastFifoRecvStreamBox` | Reserved SharedBox SharedStream slots | A stream reader receives `(word_offset, uint64_array)` items, including across processes |

See [README.md](README.md) for installation and usage examples.

## Source layout

| File | Responsibility |
| --- | --- |
| [src/lib.rs](src/lib.rs) | Python module, common configuration validation, queue reader, worker loop and diagnostics |
| [src/streambox.rs](src/streambox.rs) | Optional SharedStream reader, native slot writes and synthetic source |
| [bridge/stream_box.h](bridge/stream_box.h), [bridge/stream_box.cpp](bridge/stream_box.cpp) | C ABI wrapping SharedBox's C++ stream API |
| [build.rs](build.rs) | Compiles the C++ bridge when the `streambox` feature is enabled |
| [src/tests.rs](src/tests.rs), [tests/](tests/) | Queue, lifecycle and stream integration tests |

## FIFO acquisition

Constructing a reader validates its configuration; it does not open the FPGA.
`thread_start()` spawns the worker, which opens an NI session through
`nifpga_dll::Session`, then calls `open_read_fifo::<u64>()`. Session and FIFO
objects remain local to the worker and are released when it exits. Startup is
asynchronous: a successful `thread_start()` does not establish that the FIFO
opened successfully. Check status for worker errors; the stream reader also
reports `fifo_ready` and `actual_fifo_depth`.

Both workers query availability with a zero-length read and use NI reads with
a timeout argument of zero. They use the returned remaining-word count to
continue reading without a separate availability query for every chunk.

Sizes are measured in U64 words, not bytes. The maximum read size is:

```text
chunk_words = (fifo_reading_buffer // min_packet) * min_packet
```

Each read takes at most this many words and is rounded down to a multiple of
`min_packet`. For example, a buffer of 10 words with `min_packet=4` permits
reads of at most 8 words. An incomplete packet stays in the FIFO until enough
words arrive; stopping does not flush that tail. This is size alignment only:
the library does not inspect packet contents or decode the FPGA data format.

`dma_buffer_size` requests the NI FIFO depth. It is separate from the Rust read
buffer, queue capacity and stream capacity; the driver can return a different
actual depth.

## Queue path

The queue worker reads into a reusable Rust vector. After each successful read,
it copies the valid words into a new vector and moves that vector into a
Crossbeam channel. The default channel is unbounded; `max_queue_chunks` selects
a bounded channel instead.

The Python getters repeatedly call `try_recv()` until the channel is empty and
append the chunks into a combined vector. They return immediately when no data
is available, with an empty result. Chunk boundaries are not preserved, and the
drain is not a snapshot: chunks arriving during the call can also be included.

`get_data()` and `get_data_as_list()` convert the combined vector into Python
integers; `get_data_as_ntuple()` builds a tuple. `get_data_as_numpy()` transfers
ownership of the combined vector to a one-dimensional `uint64` NumPy array
without another sample copy. The earlier copies into queued chunks and into
the combined vector still occur.

For a bounded queue, the maximum queued sample payload is approximately
`max_queue_chunks * chunk_words * 8` bytes. This excludes vector/channel
bookkeeping, the worker buffer, results being assembled by a getter and NI's
DMA buffers. An unbounded queue can keep growing if Python falls behind.

### Overflow and errors

The worker uses `try_send()`, so it never waits for space in a full queue.
On overflow it rejects the newly read chunk, records `queue_overflow`,
`elements_dropped` and `last_error`, then exits. The next data getter raises
`OverflowError` once before draining anything. Later getters can retrieve the
previously accepted chunks. `elements_dropped` counts the rejected chunk; it
does not measure any subsequent data loss in the FPGA or driver.

NI open, poll and read failures also stop the worker and populate `last_error`.
These failures are reported through status rather than raised by data getters.
`chunks_sent` and `elements_sent` count accepted chunks and words, not words
already consumed by Python.

## SharedStream path

This path is compiled only with Cargo's `streambox` feature. Python creates a
SharedStream and exports its `sharedbox_stream` capsule during construction.
The C++ bridge takes the exported handle, validates the stream schema and
capacity, and claims a single sender. The native sender moves into the worker;
no Python object is accessed on the acquisition path.

The supported item is a two-member tuple: an integer word offset followed by a
one-dimensional, variable-length `uint64` array with a fixed maximum shape.
`create_stream()` constructs this schema. The bridge derives member offsets
from the schema, including alignment and the array's 64-byte shape metadata;
the Rust worker does not assume a fixed payload offset. Its rounded read
buffer must fit in one slot.

For each block, the worker:

1. Checks the stop flag and confirms at least one live reader exists.
2. Reserves a writable stream slot, waiting for space if necessary.
3. Writes the cumulative word offset and array length into the item metadata.
4. Creates a temporary mutable `u64` slice over the reserved payload and passes
   it directly to the NI FIFO read.
5. Publishes the slot and advances the offset by the number of words read.

The slice is used only while the worker owns the reservation. A failed read
abandons the slot, so consumers never receive that incomplete item. The offset
starts at zero and counts words, not chunks or bytes. It differs from the
internal stream publication position returned by the bridge.

This removes the queue path's intermediate producer vectors and copies.
SharedStream consumers still copy data when receiving it, so this is not an
end-to-end zero-copy path and does not by itself guarantee higher throughput.
The bridge also exposes `sbox_send_samples()` for copying an existing buffer;
the acquisition worker uses the reserve/read/publish path instead.

### Backpressure and diagnostics

Register readers before starting acquisition. Lossless readers retain slots
until consumed; a full stream makes the producer wait before reading more FIFO
data. Reservations use waits of at most 20 ms so the worker can check its stop
flag between attempts. If the overall `stream_timeout_ms` expires, acquisition
stops with an error. The worker does not evict readers to recover space.
A missing or disconnected reader also causes an error.

Waiting protects committed stream items, but it does not pause the FPGA source:
NI buffering must absorb incoming data while the worker waits. Use a lossless
reader for complete recording; a `latest` reader can skip items by design.

`get_status()` distinguishes successful publication from failure:

- `chunks_sent` and `elements_sent` count committed items and words.
- `unpublished_elements` counts words read successfully but abandoned after a
  reader disconnect or publication failure.
- `failed_read_requested_elements` records the requested size of a failed NI
  read; partial consumption by the driver is unknown.
- `stream_timeouts` counts reservation deadlines reached; `last_error` records
  the worker failure, and `ended` marks worker completion or explicit stop.

## Thread lifecycle

Both readers expose `thread_start()`, `thread_is_running()` and `thread_stop()`.
Stopping requests termination and joins the worker while releasing the GIL
through PyO3's `Python::detach()`. Repeated stops are safe. Stop latency still
depends on any NI driver call in progress.

For the queue reader, starting while running is a no-op. A later start can
reuse the reader and resets diagnostics, but does not clear queued data. Stop
and drain it before restarting to avoid mixing acquisitions. Its stop flag is
protected by a mutex. When no complete packet is available, `delay_us` controls
the sleep before polling; zero allows continuous polling. Call `thread_stop()`
explicitly: the queue reader has no custom destructor that stops and joins it.

The stream reader uses an atomic stop flag and interruptible parked sleeps.
When idle, it parks for at least 50 microseconds. Its sender is closed when the
worker exits, which permanently ends the stream; consumers can drain committed
items before `sharedbox.EndOfStream`. It permits only one start. Stopping before
starting also closes its sender. Create a fresh stream and reader for each
acquisition. A Rust `Drop` implementation additionally requests stop and joins
the stream worker when the Python object is destroyed.

## Build boundary and verification

Maturin builds the Rust `cdylib` as a Python extension. Default source builds
include the queue reader only. With `--features streambox`, `build.rs` locates
SharedBox headers through `SHAREDBOX_INCLUDE` or the Python interpreter selected
by `PYO3_PYTHON`, and compiles the bridge as C++20. The bridge uses SharedBox
0.12 stream internals for live-reader checks, so header compatibility matters.
Installing the Python `streambox` extra supplies the dependency; it does not
enable the Cargo feature in a source build.

The NI dependency uses Windows raw dynamic linking. Building does not require
NI software, but loading the extension requires a compatible `NiFpga.dll`.
NI binaries are not bundled.

Rust tests cover queue overflow, retained data, GIL release during shutdown
and early stop. Python tests cover public configuration and lifecycle behavior.
The stream tests use `NifpgaFastFifoRecvStreamBox.synthetic()`, which fills slots
with predictable words through the same reservation/publication path without
opening FPGA hardware. They cover spawned consumers, wraparound, backpressure,
disconnects, failed reads, schema validation and end-of-stream behavior. These
tests still require the NI runtime to load the extension and do not validate
hardware timing or sustained acquisition throughput. See the README for test
commands; wheel packaging and dynamic imports are checked separately by CI.

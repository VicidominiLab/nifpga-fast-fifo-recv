# nifpga-fast-fifo-recv

Read NI FPGA U64 FIFOs from a native worker thread while Python processes the
results. Choose the existing queue reader or publish directly into a SharedBox
SharedStream for consumption across processes.

Windows x64, CPython 3.10-3.14. StreamBox requires Python 3.11+ and SharedBox 0.12.x.
This is an unofficial library, unaffiliated with NI.

See [Implementation notes](IMPLEMENTATION.md) for the worker loops, buffering,
SharedStream bridge, error handling and thread lifecycle.

## Install

```sh
pip install nifpga-fast-fifo-recv
# SharedStream support (Python 3.11+):
pip install "nifpga-fast-fifo-recv[streambox]"
```

Install the official NI runtime and hardware drivers separately. Importing the
module requires a compatible 64-bit `NiFpga.dll`. Builds do not require NI software;
NI libraries are dynamically linked and are never bundled or redistributed.

## Queue reader

```python
from nifpga_fast_fifo_recv import NifpgaFastFifoRecv

fifo = NifpgaFastFifoRecv(
    bitfile="myfile.lvbitx",
    signature=bitfile_signature,
    ni_address="RIO0",
    fifo=fifo_number,
    run=False,
    close_on_reset=True,
    dma_buffer_size=500_000,
    fifo_reading_buffer=10_000,
    min_packet=2,
    max_queue_chunks=100,
)
fifo.thread_start()
try:
    for _ in range(100):
        words = fifo.get_data_as_numpy()
        # Process words here; empty arrays mean no queued data is available yet.
finally:
    fifo.thread_stop()
```

With `run=False`, load and run the same bitfile first, for example through
[`nifpga.Session`](https://github.com/ni/nifpga-python). Use `run=True` when this reader should run the bitfile itself.
To obtain the signature and FIFO number:

```python
import nifpga

bitfile = nifpga.Bitfile("myfile.lvbitx")
bitfile_signature = bitfile.signature
fifo_number = bitfile.fifos["MYFIFO"].number
```

`get_data()` and `get_data_as_list()` return a list; `get_data_as_ntuple()` returns
a tuple. Each getter drains the available queue. `get_conf()` returns configuration;
`get_status()` reports acquisition counters and errors. Enable `debug=True` for
routine startup and shutdown messages. `thread_stop()` is safe to repeat and
releases the GIL while joining the worker.

The queue is unlimited unless `max_queue_chunks` is set. Each chunk holds at most
`fifo_reading_buffer` U64 words, rounded down to a multiple of `min_packet`.
The example bounds queued samples to about 8 MB, plus bookkeeping and other buffers.
If the queue fills, acquisition stops: `queue_overflow` becomes true and
`elements_dropped` records the rejected chunk. The next data getter raises
`OverflowError` once; subsequent calls can drain accepted chunks. Stop and drain
before restarting, which resets diagnostics.

## SharedStream reader

Python 3.11-3.14 release wheels include `NifpgaFastFifoRecvStreamBox`. Install the
`streambox` extra to add its Python dependency. The native worker reads directly
into reserved stream slots; consumers receive `(word_offset, uint64_array)` items.
The offset counts words, starting at zero.

```python
from nifpga_fast_fifo_recv import NifpgaFastFifoRecvStreamBox, create_stream

stream = create_stream(max_samples=65_536, capacity=16)
reader = stream.reader(mode="lossless", start="oldest")  # Register before capture.
fifo = NifpgaFastFifoRecvStreamBox(
    bitfile="myfile.lvbitx", signature=bitfile_signature, ni_address="RIO0",
    fifo=fifo_number, run=False, close_on_reset=True,
    fifo_reading_buffer=65_536, min_packet=2,
    stream=stream, stream_timeout_ms=1000,
)
try:
    fifo.thread_start()
    for _ in range(100):
        position, words = reader.receive(timeout=2)
        # Process words here; keep receiving while acquisition runs.
finally:
    fifo.thread_stop()
    reader.close()
    stream.close()
    stream.unlink()
```

The rounded reading buffer must fit one stream slot. Missing or disconnected
readers, a full lossless stream exceeding `stream_timeout_ms`, or NI errors stop
the worker and set `get_status()["last_error"]`. Stop interrupts stream waits;
a blocked NI driver call still depends on the driver. Consumers can drain committed
items before `sharedbox.EndOfStream`. Stopping permanently ends the stream:
create a fresh stream and reader for another acquisition.

This reader has no `get_data*()` methods. It removes intermediate producer copies;
consumers still copy data, and no throughput improvement is guaranteed.

## Build and release

Use Rust and a Windows toolchain. StreamBox also needs a C++20 compiler and
SharedBox headers. A source build keeps StreamBox optional:

```powershell
python -m pip install maturin "sharedbox>=0.12,<0.13"
$env:PYO3_PYTHON = (Get-Command python).Source
cargo clean --release -p nifpga-fast-fifo-recv
python -m maturin build --release --features streambox --auditwheel repair --out dist
```

Omit `--features streambox` for a queue-only build, including Python 3.10.
Headers are discovered through `PYO3_PYTHON` or `SHAREDBOX_INCLUDE`. Install the
built wheel and run the hardware-free checks (imports require the NI runtime):

```powershell
cargo test --locked
python -m unittest discover -s tests -v
```

[GitHub Actions](.github/workflows/publish.yml) builds CPython 3.10-3.14 Windows
x64 wheels without NI software, checks metadata, StreamBox presence on 3.11+,
and external NI linkage, and creates a source distribution. Pushes to `main`,
pull requests, and manual runs produce artifacts. A tag matching `Cargo.toml`
(for example `v0.103.0`) publishes to PyPI through Trusted Publishing.
Configure the PyPI publisher for owner `VicidominiLab`, this repository, workflow
`publish.yml`, and environment `pypi` before tagging.

For local builds with MSYS2 UCRT64 and the Windows Python launcher:

```powershell
.\scripts\release.ps1 -PythonVersion 3.10,3.11,3.12,3.13,3.14 -OutDir dist-release
```

The script builds StreamBox on 3.11+, validates wheels, and runs runtime tests.
Use `-SkipTests` on machines without NI software. Upload is separate: add
`-Publish` with Twine credentials configured, or `-Repository testpypi -Publish`
for TestPyPI. Use a fresh output directory for each release.

## License

[MIT](LICENSE.md). Copyright Istituto Italiano di Tecnologia.

## NI libraries and dynamic linking

Before importing or using this package, install the official NI runtime and
hardware drivers, including a compatible 64-bit `NiFpga.dll`, obtained from NI
under the required NI licenses. This package provides neither NI software nor
its license; the project's MIT license covers only this project's code.

The package links dynamically to your installed `NiFpga.dll`. No proprietary NI
code or binaries are included, statically linked, or redistributed. Release
checks reject bundled NI libraries and verify dynamic NI API imports.

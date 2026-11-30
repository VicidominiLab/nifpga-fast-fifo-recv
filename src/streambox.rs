//! Optional direct-to-SharedStream worker. The legacy Crossbeam reader is untouched.
use super::{round_down_to_packet, Configuration};
use nifpga_dll::Session;
use pyo3::{
    exceptions::{PyRuntimeError, PyValueError},
    ffi::c_str,
    prelude::*,
    types::PyDict,
};
use std::{
    ffi::c_void,
    ptr::NonNull,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

unsafe extern "C" {
    fn sbox_acquire_checked(
        capsule: *mut c_void,
        hash: u64,
        required: u64,
        code: *mut i32,
    ) -> *mut c_void;
    fn sbox_max_samples(h: *const c_void) -> u64;
    fn sbox_data_offset(h: *const c_void) -> u64;
    fn sbox_reader_count(h: *const c_void) -> u32;
    fn sbox_begin(h: *mut c_void, timeout: f64, code: *mut i32) -> *mut u8;
    fn sbox_prepare(h: *mut c_void, position: u64, n: u32) -> i32;
    fn sbox_publish(h: *mut c_void, code: *mut i32) -> i64;
    fn sbox_abandon(h: *mut c_void);
    fn sbox_close(h: *mut c_void);
}

struct Sender(NonNull<c_void>);
// The bridge handle and its reservation move to exactly one worker thread.
unsafe impl Send for Sender {}
// Shared references never access its native pointer; slot operations require &mut.
unsafe impl Sync for Sender {}
impl Drop for Sender {
    fn drop(&mut self) {
        unsafe { sbox_close(self.0.as_ptr()) }
    }
}

#[derive(Default)]
struct Status {
    ready: bool,
    ended: bool,
    chunks: u64,
    words: u64,
    actual_depth: usize,
    unpublished: u64,
    failed_read_requested: u64,
    timeouts: u64,
    error: Option<String>,
}
type SharedStatus = Arc<Mutex<Status>>;
fn status(s: &SharedStatus) -> std::sync::MutexGuard<'_, Status> {
    s.lock().unwrap_or_else(|e| e.into_inner())
}

fn publish_block<F>(
    sender: &mut Sender,
    stop: &AtomicBool,
    state: &SharedStatus,
    timeout: Duration,
    position: u64,
    count: usize,
    fill: F,
) -> Result<Option<usize>, String>
where
    F: FnOnce(&mut [u64]) -> Result<usize, String>,
{
    let h = sender.0.as_ptr();
    let deadline = Instant::now() + timeout;
    let base = loop {
        if stop.load(Ordering::Acquire) {
            return Ok(None);
        }
        if unsafe { sbox_reader_count(h) } == 0 {
            return Err("SharedStream has no live readers".into());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            status(state).timeouts += 1;
            return Err(
                "SharedStream reservation timed out; acquisition stopped without dropping readers"
                    .into(),
            );
        }
        let mut code = 0;
        let slot = unsafe { sbox_begin(h, remaining.as_secs_f64().min(0.02), &mut code) };
        if !slot.is_null() {
            break slot;
        }
        if code != -7 && code != -6 {
            return Err(format!("SharedStream reservation failed ({code})"));
        }
    };
    if stop.load(Ordering::Acquire) {
        unsafe { sbox_abandon(h) };
        return Ok(None);
    }
    if unsafe { sbox_reader_count(h) } == 0 {
        unsafe { sbox_abandon(h) };
        return Err("SharedStream readers disconnected before FIFO read".into());
    }
    let code = unsafe { sbox_prepare(h, position, count as u32) };
    if code != 0 {
        unsafe { sbox_abandon(h) };
        return Err(format!("SharedStream item bounds rejected ({code})"));
    }
    // The validated slot is aligned for u64, owned exclusively until publish or
    // abandon, and the mapped storage contains initialized bytes. No slice escapes.
    let offset = unsafe { sbox_data_offset(h) } as usize;
    let samples = unsafe { std::slice::from_raw_parts_mut(base.add(offset).cast::<u64>(), count) };
    let remaining = match fill(samples) {
        Ok(n) => n,
        Err(e) => {
            unsafe { sbox_abandon(h) };
            status(state).failed_read_requested = count as u64;
            return Err(e);
        }
    };
    if unsafe { sbox_reader_count(h) } == 0 {
        unsafe { sbox_abandon(h) };
        status(state).unpublished += count as u64;
        return Err("SharedStream readers disconnected after FIFO read".into());
    }
    let mut code = 0;
    if unsafe { sbox_publish(h, &mut code) } < 0 {
        unsafe { sbox_abandon(h) };
        status(state).unpublished += count as u64;
        return Err(format!("SharedStream publication failed ({code})"));
    }
    let mut s = status(state);
    s.chunks += 1;
    s.words += count as u64;
    Ok(Some(remaining))
}

#[derive(Clone)]
struct Synthetic {
    words: u64,
    fail_after: Option<u64>,
}

fn acquire(
    conf: Configuration,
    mut sender: Sender,
    stop: Arc<AtomicBool>,
    state: SharedStatus,
    timeout: Duration,
    synthetic: Option<Synthetic>,
) -> Result<(), String> {
    if stop.load(Ordering::Acquire) {
        return Ok(());
    }
    let chunk = round_down_to_packet(conf.fifo_reading_buffer, conf.min_packet);
    if let Some(source) = synthetic {
        status(&state).ready = true;
        let mut position = 0;
        while position < source.words && !stop.load(Ordering::Acquire) {
            let count = (source.words - position).min(chunk as u64) as usize;
            let sent = publish_block(
                &mut sender,
                &stop,
                &state,
                timeout,
                position,
                count,
                |samples| {
                    if source.fail_after.is_some_and(|n| position >= n) {
                        return Err("Synthetic FIFO read failure; reservation abandoned".into());
                    }
                    for (i, sample) in samples.iter_mut().enumerate() {
                        *sample = (1u64 << 60) + position + i as u64;
                    }
                    Ok(0)
                },
            )?;
            if sent.is_none() {
                break;
            }
            position += count as u64;
            if conf.delay_us > 0 {
                thread::park_timeout(Duration::from_micros(conf.delay_us));
            }
        }
        return Ok(());
    }
    let session = Session::open(
        &conf.bit_file,
        &conf.signature,
        &conf.ni_address,
        conf.run,
        conf.close_on_reset,
    )
    .map_err(|e| format!("Failed to open FPGA session: {e}"))?;
    if stop.load(Ordering::Acquire) {
        return Ok(());
    }
    let (reader, depth) = session
        .open_read_fifo::<u64>(conf.fifo, conf.dma_buffer_size)
        .map_err(|e| format!("Failed to open FIFO: {e}"))?;
    {
        let mut s = status(&state);
        s.actual_depth = depth;
        s.ready = true;
    }
    let mut position = 0u64;
    let mut remaining = 0;
    while !stop.load(Ordering::Acquire) {
        if remaining < conf.min_packet {
            remaining = reader
                .read(&mut [], 0)
                .map_err(|e| format!("FIFO availability poll failed: {e}"))?;
            if remaining < conf.min_packet {
                thread::park_timeout(Duration::from_micros(conf.delay_us.max(50)));
                continue;
            }
        }
        let count = round_down_to_packet(remaining.min(chunk), conf.min_packet);
        match publish_block(
            &mut sender,
            &stop,
            &state,
            timeout,
            position,
            count,
            |samples| {
                reader
                    .read(samples, 0)
                    .map_err(|e| format!("NI FIFO read failed (partial consumption unknown): {e}"))
            },
        )? {
            Some(n) => {
                remaining = n;
                position += count as u64;
            }
            None => break,
        }
    }
    Ok(())
}

#[pyclass]
pub struct NifpgaFastFifoRecvStreamBox {
    conf: Configuration,
    sender: Option<Sender>,
    handle: Option<JoinHandle<()>>,
    stop: Arc<AtomicBool>,
    state: SharedStatus,
    timeout: Duration,
    synthetic: Option<Synthetic>,
    started: bool,
    slot_words: u64,
}

impl NifpgaFastFifoRecvStreamBox {
    fn construct(
        py: Python<'_>,
        stream: &Bound<'_, PyAny>,
        conf: Configuration,
        timeout_ms: u64,
    ) -> PyResult<Self> {
        conf.validate()?;
        if timeout_ms == 0 || timeout_ms > 60_000 {
            return Err(PyValueError::new_err(
                "stream_timeout_ms must be in 1..60000",
            ));
        }
        if conf.fifo_reading_buffer > u32::MAX as usize {
            return Err(PyValueError::new_err(
                "FIFO block exceeds bridge size limit",
            ));
        }
        let sb = py.import("sharedbox")?;
        if !stream.is_instance(&sb.getattr("SharedStream")?)? {
            return Err(PyValueError::new_err(
                "stream must be a sharedbox SharedStream",
            ));
        }
        let capsule = stream.call_method0("__sharedbox_stream__")?;
        let ptr = unsafe {
            pyo3::ffi::PyCapsule_GetPointer(capsule.as_ptr(), c_str!("sharedbox_stream").as_ptr())
        };
        if ptr.is_null() {
            return Err(PyErr::fetch(py));
        }
        let mut code = 0;
        let h = unsafe {
            sbox_acquire_checked(
                ptr,
                0,
                round_down_to_packet(conf.fifo_reading_buffer, conf.min_packet) as u64,
                &mut code,
            )
        };
        let h = NonNull::new(h).ok_or_else(|| PyValueError::new_err(format!("Invalid/unavailable acquisition stream ({code}); expected tuple[int or uint64, MaxShape 1D uint64 array] with sufficient capacity")))?;
        let slot_words = unsafe { sbox_max_samples(h.as_ptr()) };
        Ok(Self {
            conf,
            sender: Some(Sender(h)),
            handle: None,
            stop: Arc::new(AtomicBool::new(false)),
            state: Arc::new(Mutex::new(Status::default())),
            timeout: Duration::from_millis(timeout_ms),
            synthetic: None,
            started: false,
            slot_words,
        })
    }
    fn request_stop(&self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = &self.handle {
            handle.thread().unpark();
        }
    }
}

#[pymethods]
impl NifpgaFastFifoRecvStreamBox {
    #[new]
    #[pyo3(signature = (bitfile="X", signature="ABCD12345678", ni_address="RIO0", run=false, close_on_reset=false, fifo=0, dma_buffer_size=50000, fifo_reading_buffer=10000, min_packet=1, delay_us=0, debug=false, *, stream, stream_timeout_ms=1000))]
    fn new(
        py: Python<'_>,
        bitfile: &str,
        signature: &str,
        ni_address: &str,
        run: bool,
        close_on_reset: bool,
        fifo: u32,
        dma_buffer_size: usize,
        fifo_reading_buffer: usize,
        min_packet: usize,
        delay_us: u64,
        debug: bool,
        stream: &Bound<'_, PyAny>,
        stream_timeout_ms: u64,
    ) -> PyResult<Self> {
        Self::construct(
            py,
            stream,
            Configuration {
                bit_file: bitfile.into(),
                signature: signature.into(),
                ni_address: ni_address.into(),
                run,
                close_on_reset,
                fifo,
                dma_buffer_size,
                fifo_reading_buffer,
                min_packet,
                delay_us,
                debug,
                max_queue_chunks: None,
            },
            stream_timeout_ms,
        )
    }

    /// Hardware-free source using the identical reservation/publication path.
    #[staticmethod]
    #[pyo3(signature = (stream, total_words, chunk_words=8, min_packet=1, stream_timeout_ms=1000, delay_us=0, fail_after=None))]
    fn synthetic(
        py: Python<'_>,
        stream: &Bound<'_, PyAny>,
        total_words: u64,
        chunk_words: usize,
        min_packet: usize,
        stream_timeout_ms: u64,
        delay_us: u64,
        fail_after: Option<u64>,
    ) -> PyResult<Self> {
        if min_packet == 0 || total_words % min_packet as u64 != 0 {
            return Err(PyValueError::new_err(
                "Synthetic words must align to min_packet",
            ));
        }
        let mut reader = Self::new(
            py,
            "synthetic",
            "synthetic",
            "synthetic",
            false,
            false,
            0,
            chunk_words,
            chunk_words,
            min_packet,
            delay_us,
            false,
            stream,
            stream_timeout_ms,
        )?;
        reader.synthetic = Some(Synthetic {
            words: total_words,
            fail_after,
        });
        Ok(reader)
    }

    fn thread_start(&mut self) -> PyResult<()> {
        if self.started {
            return Err(PyRuntimeError::new_err(
                "Reader already started; use a fresh stream and reader for each acquisition",
            ));
        }
        let sender = self
            .sender
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("Reader closed; use a fresh stream"))?;
        let (conf, stop, state, timeout, synthetic) = (
            self.conf.clone(),
            self.stop.clone(),
            self.state.clone(),
            self.timeout,
            self.synthetic.clone(),
        );
        self.started = true;
        self.handle = Some(thread::spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                acquire(conf, sender, stop, state.clone(), timeout, synthetic)
            }));
            let mut s = status(&state);
            s.error = match result {
                Ok(Ok(())) => None,
                Ok(Err(e)) => Some(e),
                Err(_) => Some("Native stream worker panicked".into()),
            };
            s.ended = true;
        }));
        Ok(())
    }

    fn thread_stop(&mut self, py: Python<'_>) -> PyResult<()> {
        self.request_stop();
        if let Some(handle) = self.handle.take() {
            if py.detach(move || handle.join()).is_err() {
                status(&self.state).error = Some("Native stream worker panicked".into());
            }
        }
        self.sender.take();
        status(&self.state).ended = true;
        Ok(())
    }

    fn thread_is_running(&self) -> bool {
        self.handle.as_ref().is_some_and(|h| !h.is_finished())
    }

    fn get_status(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let d = PyDict::new(py);
        let s = status(&self.state);
        d.set_item("running", self.thread_is_running())?;
        d.set_item("fifo_ready", s.ready)?;
        d.set_item("ended", s.ended)?;
        d.set_item("chunks_sent", s.chunks)?;
        d.set_item("elements_sent", s.words)?;
        d.set_item("actual_fifo_depth", s.actual_depth)?;
        d.set_item("unpublished_elements", s.unpublished)?;
        d.set_item("failed_read_requested_elements", s.failed_read_requested)?;
        d.set_item("stream_timeouts", s.timeouts)?;
        d.set_item("last_error", s.error.clone())?;
        Ok(d.into())
    }

    fn get_conf(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let d = PyDict::new(py);
        d.set_item("backend", "sharedstream")?;
        d.set_item("fifo", self.conf.fifo)?;
        d.set_item("min_packet", self.conf.min_packet)?;
        d.set_item("fifo_reading_buffer", self.conf.fifo_reading_buffer)?;
        d.set_item("dma_buffer_size", self.conf.dma_buffer_size)?;
        d.set_item("slot_words", self.slot_words)?;
        d.set_item("stream_timeout_ms", self.timeout.as_millis())?;
        d.set_item("sequence_unit", "cumulative_words")?;
        Ok(d.into())
    }
}

impl Drop for NifpgaFastFifoRecvStreamBox {
    fn drop(&mut self) {
        self.request_stop();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[pyfunction]
#[pyo3(signature = (max_samples, capacity=16, max_readers=1))]
pub fn create_stream(
    py: Python<'_>,
    max_samples: usize,
    capacity: usize,
    max_readers: usize,
) -> PyResult<Py<PyAny>> {
    if max_samples == 0 {
        return Err(PyValueError::new_err("max_samples must be positive"));
    }
    let locals = PyDict::new(py);
    locals.set_item("np", py.import("numpy")?)?;
    let sb = py.import("sharedbox")?;
    locals.set_item("Annotated", py.import("typing")?.getattr("Annotated")?)?;
    locals.set_item("MaxShape", sb.getattr("MaxShape")?)?;
    locals.set_item("DType", sb.getattr("DType")?)?;
    locals.set_item("n", max_samples)?;
    let item = py.eval(
        c_str!("tuple[int, Annotated[np.ndarray, MaxShape((n,)), DType('uint64')]]"),
        None,
        Some(&locals),
    )?;
    let kwargs = PyDict::new(py);
    kwargs.set_item("capacity", capacity)?;
    kwargs.set_item("max_readers", max_readers)?;
    Ok(sb
        .getattr("SharedStream")?
        .getattr("create")?
        .call((item,), Some(&kwargs))?
        .unbind())
}

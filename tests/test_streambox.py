"""Native stream path tested without opening NI hardware."""
import multiprocessing as mp
import time
import unittest
from typing import Annotated

import numpy as np
import nifpga_fast_fifo_recv as native

try:
    from sharedbox import SharedStream, MaxShape, DType, EndOfStream
except ImportError:
    SharedStream = None


def consume(stream, pipe):
    reader = stream.reader(mode="lossless", start="oldest")
    try:
        pipe.send("ready")
        position = 0
        while True:
            try:
                start, words = reader.receive(timeout=5)
            except EndOfStream:
                break
            assert start == position
            np.testing.assert_array_equal(words, np.arange(position, position+len(words), dtype=np.uint64)+(1 << 60))
            position += len(words)
        pipe.send(position)
    finally:
        reader.close()
        stream.close()
        pipe.close()


@unittest.skipUnless(SharedStream is not None and hasattr(native, "NifpgaFastFifoRecvStreamBox"), "optional streambox build")
class NativeStreamTests(unittest.TestCase):
    def setUp(self):
        self.streams = []
        self.workers = []
        self.readers = []

    def stream(self, **options):
        stream = native.create_stream(8, **options)
        self.streams.append(stream)
        return stream

    def reader(self, stream):
        reader = stream.reader(mode="lossless", start="oldest")
        self.readers.append(reader)
        return reader

    def worker(self, stream, words=32, **options):
        worker = native.NifpgaFastFifoRecvStreamBox.synthetic(stream, words, **options)
        self.workers.append(worker)
        return worker

    def finished(self, worker):
        deadline = time.monotonic()+5
        while not worker.get_status()["ended"]:
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.002)
        return worker.get_status()

    def tearDown(self):
        for worker in self.workers:
            worker.thread_stop()
        for reader in self.readers:
            reader.close()
        for stream in self.streams:
            stream.close()
            stream.unlink()

    def test_spawned_consumer_wraparound_exact_words_and_positions(self):
        stream = self.stream(capacity=2)
        context = mp.get_context("spawn")
        parent, child = context.Pipe()
        process = context.Process(target=consume, args=(stream, child))
        process.start()
        child.close()
        try:
            self.assertTrue(parent.poll(10))
            self.assertEqual(parent.recv(), "ready")
            worker = self.worker(stream, words=300, chunk_words=8, min_packet=2)
            worker.thread_start()
            self.assertTrue(parent.poll(10))
            self.assertEqual(parent.recv(), 300)
            process.join(5)
            self.assertEqual(process.exitcode, 0)
            self.assertEqual(self.finished(worker)["elements_sent"], 300)
            self.assertIsNone(worker.get_status()["last_error"])
        finally:
            if process.is_alive():
                process.terminate()
                process.join(5)
            parent.close()

    def test_full_lossless_stream_reports_timeout_without_consuming_more(self):
        stream = self.stream(capacity=2)
        reader = self.reader(stream)
        worker = self.worker(stream, words=100, stream_timeout_ms=50)
        worker.thread_start()
        status = self.finished(worker)
        self.assertIn("timed out", status["last_error"])
        self.assertEqual(status["elements_sent"], 16)
        self.assertEqual(status["unpublished_elements"], 0)
        self.assertEqual(status["stream_timeouts"], 1)
        self.assertEqual([reader.receive(timeout=1)[0] for _ in range(2)], [0, 8])
        with self.assertRaises(EndOfStream):
            reader.receive(timeout=1)

    def test_stop_interrupts_long_reservation_and_restart_requires_fresh_stream(self):
        stream = self.stream(capacity=2)
        self.reader(stream)
        worker = self.worker(stream, words=100, stream_timeout_ms=60000)
        worker.thread_start()
        deadline = time.monotonic()+3
        while worker.get_status()["elements_sent"] < 16:
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.002)
        start = time.monotonic()
        worker.thread_stop()
        self.assertLess(time.monotonic()-start, 1)
        worker.thread_stop()
        with self.assertRaisesRegex(RuntimeError, "fresh"):
            worker.thread_start()

    def test_failed_read_abandons_slot(self):
        stream = self.stream()
        reader = self.reader(stream)
        worker = self.worker(stream, fail_after=8)
        worker.thread_start()
        status = self.finished(worker)
        self.assertIn("reservation abandoned", status["last_error"])
        self.assertEqual(status["failed_read_requested_elements"], 8)
        self.assertEqual(status["elements_sent"], 8)
        self.assertEqual(reader.receive(timeout=1)[0], 0)
        with self.assertRaises(EndOfStream):
            reader.receive(timeout=1)

    def test_capacity_rejection_does_not_end_stream(self):
        stream = self.stream()
        with self.assertRaises(ValueError):
            self.worker(stream, chunk_words=16)
        reader = self.reader(stream)
        worker = self.worker(stream, words=8)
        worker.thread_start()
        self.assertEqual(len(reader.receive(timeout=2)[1]), 8)
        self.assertIsNone(self.finished(worker)["last_error"])

    def test_schema_rejection(self):
        for item in (tuple[Annotated[np.ndarray, MaxShape((8,)), DType("uint64")], int],
                     tuple[int, Annotated[np.ndarray, MaxShape((8,)), DType("uint32")]],
                     tuple[int, Annotated[np.ndarray, MaxShape((2, 4)), DType("uint64")]],
                     tuple[float, Annotated[np.ndarray, MaxShape((8,)), DType("uint64")]]):
            with self.subTest(item=item):
                stream = SharedStream.create(item, capacity=2)
                self.streams.append(stream)
                with self.assertRaises(ValueError):
                    self.worker(stream)
                sender = stream.sender()
                sender.close()

    def test_second_sender_and_missing_reader_are_errors(self):
        stream = self.stream()
        first = self.worker(stream)
        with self.assertRaises(ValueError):
            self.worker(stream)
        first.thread_start()
        self.assertIn("no live readers", self.finished(first)["last_error"])

    def test_reader_disconnect_stops_native_acquisition(self):
        stream = self.stream()
        reader = self.reader(stream)
        worker = self.worker(stream, words=10000, delay_us=50000)
        worker.thread_start()
        reader.receive(timeout=2)
        reader.close()
        self.assertIn("live readers", self.finished(worker)["last_error"])

    def test_latest_subscriber_does_not_stall_lossless_recording(self):
        stream = self.stream(capacity=2, max_readers=2)
        reader = self.reader(stream)
        latest = stream.reader(mode="latest", start="oldest")
        self.readers.append(latest)
        worker = self.worker(stream, words=300)
        worker.thread_start()
        count = 0
        first = None
        while True:
            try:
                position, words = reader.receive(timeout=2)
            except EndOfStream:
                break
            self.assertEqual(position, count)
            np.testing.assert_array_equal(words, np.arange(count, count+len(words), dtype=np.uint64)+(1 << 60))
            if first is None:
                first = words
            count += len(words)
        self.assertEqual(count, 300)
        self.assertIsNone(self.finished(worker)["last_error"])
        np.testing.assert_array_equal(first, np.arange(8, dtype=np.uint64)+(1 << 60))

    def test_stop_without_start_ends_stream_and_is_idempotent(self):
        stream = self.stream()
        reader = self.reader(stream)
        worker = self.worker(stream)
        worker.thread_stop()
        worker.thread_stop()
        with self.assertRaises(EndOfStream):
            reader.receive(timeout=1)
        with self.assertRaisesRegex(RuntimeError, "fresh"):
            worker.thread_start()


if __name__ == "__main__":
    unittest.main()

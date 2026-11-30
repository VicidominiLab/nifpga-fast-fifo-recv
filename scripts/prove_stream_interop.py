"""Milestone 2 proof: write FIFO samples into a SharedStream natively, GIL-free, via the C bridge.

Proves the full native path the NifpgaFastFifoRecvStreamBox flavour will use:
  Python creates the SharedStream (schema) -> exposes its capsule via __sharedbox_stream__()
  -> the native bridge takes the capsule (sbox_acquire) and checks the schema hash
  -> sbox_send_samples encodes (seq, samples[]) directly into a reserved slot and publishes it
  -> Python pre-existing reader.receive() round-trips the items back and we verify contents.
"""
import ctypes
import sys
import os
import shutil
from pathlib import Path

import numpy as np
from typing import Annotated, get_args

from sharedbox import SharedStream, get_schema_hash, MaxShape, DType

REPO = Path(__file__).resolve().parents[1]
DLL = REPO / "dist" / "stream_box.dll"
CAPSULE_NAME = b"sharedbox_stream"

# Find the C++ runtime beside the compiler on PATH, without assuming its location.
compiler = shutil.which("g++")
runtime_directory = (
    os.add_dll_directory(str(Path(compiler).resolve().parent))
    if os.name == "nt" and compiler else None
)

Seq = np.uint64
SamplesT = Annotated[np.ndarray, MaxShape((8,)), DType("uint64")]
ItemT = tuple[Seq, SamplesT]

print("== schema ==")
h = get_schema_hash(ItemT)
print("schema_hash:", h, hex(h))
print("item type:", ItemT)


def load_bridge():
    lib = ctypes.CDLL(DLL)
    # ctypes signatures
    lib.sbox_acquire.restype = ctypes.c_void_p
    lib.sbox_acquire.argtypes = [ctypes.c_void_p, ctypes.c_ulonglong, ctypes.POINTER(ctypes.c_int)]
    lib.sbox_item_size.restype = ctypes.c_ulonglong
    lib.sbox_item_size.argtypes = [ctypes.c_void_p]
    lib.sbox_seq_offset.restype = ctypes.c_ulonglong
    lib.sbox_seq_offset.argtypes = [ctypes.c_void_p]
    lib.sbox_shape_offset.restype = ctypes.c_ulonglong
    lib.sbox_shape_offset.argtypes = [ctypes.c_void_p]
    lib.sbox_data_offset.restype = ctypes.c_ulonglong
    lib.sbox_data_offset.argtypes = [ctypes.c_void_p]
    lib.sbox_send_samples.restype = ctypes.c_longlong
    lib.sbox_send_samples.argtypes = [
        ctypes.c_void_p, ctypes.c_ulonglong,
        ctypes.POINTER(ctypes.c_ulonglong), ctypes.c_uint,
        ctypes.c_double, ctypes.POINTER(ctypes.c_int),
    ]
    lib.sbox_close.argtypes = [ctypes.c_void_p]
    return lib


def capsule_pointer(capsule):
    """Return the sbx_handle* the sharedbox_stream capsule wraps."""
    papi = ctypes.pythonapi
    papi.PyCapsule_GetPointer.restype = ctypes.c_void_p
    papi.PyCapsule_GetPointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
    ptr = papi.PyCapsule_GetPointer(capsule, CAPSULE_NAME)
    if not ptr:
        raise RuntimeError("PyCapsule_GetPointer failed")
    return ptr


def main():
    lib = load_bridge()

    print("\n== create stream ==")
    stream = SharedStream.create(item_type=ItemT, capacity=64)
    reader = stream.reader(mode="lossless", start="oldest")

    print("== export capsule ==")
    capsule = stream.__sharedbox_stream__()
    handle_ptr = capsule_pointer(capsule)
    print("handle_ptr:", hex(handle_ptr))

    print("\n== take handle in native bridge ==")
    err = ctypes.c_int(0)
    sbox = lib.sbox_acquire(handle_ptr, h, ctypes.byref(err))
    print("sbox_acquire ->", hex(sbox), "err:", err.value)
    if not sbox:
        raise SystemExit("acquire failed")
    itemsize = lib.sbox_item_size(sbox)
    seq_off = lib.sbox_seq_offset(sbox)
    shape_off = lib.sbox_shape_offset(sbox)
    data_off = lib.sbox_data_offset(sbox)
    print("item_size:", itemsize)
    print("seq_off:", seq_off, "shape_off:", shape_off, "data_off:", data_off,
          "(actual layout: max-array member at 0 (shape 0, data 64), seq at 128 -> item_size 192)")

    print("\n== native GIL-free send (sbox_send_samples) ==")
    sent = []
    for i in range(5):
        samples = np.arange(i + 1, dtype=np.uint64) * 10  # variable length
        arr = (ctypes.c_ulonglong * len(samples))(*[int(v) for v in samples])
        pos = lib.sbox_send_samples(sbox, i, arr, len(samples), 1.0, ctypes.byref(err))
        assert err.value == 0 and pos >= 0, (err.value, pos)
        sent.append((i, [int(v) for v in samples]))
        print(f"  sent seq={i} samples={list(samples)} pos={pos}")

    print("\n== read back with a plain Python reader ==")
    got = {}
    for _ in range(len(sent)):
        item = reader.receive(timeout=1.0)
        seq = int(item[0])
        samples = [int(s) for s in np.asarray(item[1]).reshape(-1)]
        got[seq] = samples
    for seq, samples in sent:
        assert seq in got, f"missing seq {seq}"
        assert got[seq] == samples, f"seq {seq}: expected {samples}, got {got[seq]}"
    print("ALL ROUND-TRIPS MATCH")

    print("\n== close ==")
    lib.sbox_close(sbox)
    print("done")


if __name__ == "__main__":
    main()

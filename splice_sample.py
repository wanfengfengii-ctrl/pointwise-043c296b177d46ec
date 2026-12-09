from array import array
from dataclasses import dataclass
from functools import lru_cache
from hashlib import shake_256
from struct import pack_into
import sys

from rackwave.geometry import CHUNK, MIB

P_FIRST = 4063232
P_REMOVED = 512 * 1024 // 2
Q_FIRST = 4456448
Q_REMOVED = MIB // 2


@dataclass(frozen=True)
class Workload:
    original: bytes
    p_insert: bytes
    p_view: bytes
    q_insert: bytes
    q_view: bytes
    other: bytes

    @property
    def latest(self):
        return (('A', self.q_view), ('B', self.other))


def wave(tag, size):
    samples = array('h')
    samples.frombytes(shake_256(tag).digest(size))
    if sys.byteorder != 'little':
        samples.byteswap()
    for index, value in enumerate(samples):
        if value == -32768:
            samples[index] = -32767
        elif value == 32767:
            samples[index] = 32766
    if sys.byteorder != 'little':
        samples.byteswap()
    return bytearray(samples.tobytes())


def splice_bytes(before, first, removed, insertion):
    return before[:2 * first] + insertion + before[2 * (first + removed):]


@lru_cache(maxsize=1)
def workload():
    original = wave(b'base', 16 * MIB)
    pack_into('<h', original, 2 * P_FIRST + 16, -32768)
    p = wave(b'first splice', MIB)
    pack_into('<h', p, 7 * MIB // 8, 32767)
    q = bytes(wave(b'second splice', MIB // 2))
    original, p = bytes(original), bytes(p)
    p_view = splice_bytes(original, P_FIRST, P_REMOVED, p)
    q_view = splice_bytes(p_view, Q_FIRST, Q_REMOVED, q)
    return Workload(original, p, p_view, q, q_view, bytes(wave(b'other key', 4 * MIB)))


def chunks(raw):
    for start in range(0, len(raw), CHUNK):
        yield raw[start:start + CHUNK]


def span(raw):
    samples = array('h')
    samples.frombytes(raw)
    if sys.byteorder != 'little':
        samples.byteswap()
    return max(samples) - min(samples)

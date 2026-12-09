from hashlib import shake_256
from struct import pack

from rackwave.geometry import CHUNK

OLD_PACKS = (
    (('A', 1), ('B', 2), ('C', 3), ('A', 4), ('B', 5), ('A', 6)),
    (('C', 7), ('B', 8), ('X', 9), ('Y', 10), ('Y', 11), ('C', 12)),
)
EARLY = (('A', 13), ('B', 14), ('C', 15))
DURING = (('U', 16), ('V', 17), ('W', 18))
LATER = tuple((f'J{index:02}', 19 + index) for index in range(12))
OLD_RANGE = (('A', 6), ('B', 8), ('C', 12))
EXTREMES = pack('<hh', -32768, 32767)
PEAK = 65535


def slab(tag, index):
    seed = f'fatigue/{tag}/{index}'.encode('ascii')
    return EXTREMES + shake_256(seed).digest(CHUNK - len(EXTREMES))


def expected(tag, offset, size):
    pieces = []
    while size:
        index, inside = divmod(offset, CHUNK)
        count = min(size, CHUNK - inside)
        pieces.append(slab(tag, index)[inside:inside + count])
        offset += count
        size -= count
    return b''.join(pieces)


def chunks(tag, size):
    for offset in range(0, size, CHUNK):
        yield slab(tag, offset // CHUNK)[:min(size - offset, CHUNK)]


def add(store, rows, size):
    for key, tag in rows:
        store.put(key, chunks(tag, size), size)


def seed(store, size):
    for group in OLD_PACKS:
        add(store, group, size)
        store.flush()


def visible(*groups):
    return sorted(dict(row for group in groups for row in group).items())

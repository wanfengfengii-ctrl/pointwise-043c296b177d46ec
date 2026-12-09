from dataclasses import replace

from .entry import Entry, Source
from .geometry import CHUNK, SAMPLE_BYTES, check_key
from .metrics import Amplitude
from .pack import append_wave, new_pack, read_piece
from .visible import latest


def take_range(entry, begin, end):
    logical = 0
    parts = []
    for source in entry.segments:
        stop = logical + source.size
        lo, hi = max(begin, logical), min(end, stop)
        if lo < hi:
            displacement = lo - logical
            start = source.start
            if displacement:
                start = displacement if entry.ranges else source.start + displacement
            parts.append(Source(source.pack, start, hi - lo))
        logical = stop
        if logical >= end:
            break
    return parts


def splice(store, key, first, removed, chunks, size):
    check_key(key)
    if any(type(value) is not int or value < 0 for value in (first, removed, size)) or size % SAMPLE_BYTES:
        raise ValueError('invalid splice coordinates or replacement length')
    with store._state:
        store._ensure_open()
        before = latest(store._runs, store._log.pending).get(key)
        begin = first * SAMPLE_BYTES
        end = (first + removed) * SAMPLE_BYTES
        if before is None or store._withdrawals.hidden(before) or end > before.size:
            raise ValueError('splice is outside an available recording')
        length = before.size - (end - begin) + size
        if not length:
            raise ValueError('splice would empty the recording')
        pack = new_pack()
        try:
            start, _ = append_wave(store._volume, pack, chunks, size)
            left = take_range(before, 0, begin)
            middle = [Source(pack, start, size)] if size else []
            right = take_range(before, end, before.size)
            sequence = store._log.sequence + 1
            row = Entry(key, sequence, pack, start, length, 0, tuple(left + middle + right))
            amplitude = Amplitude()
            for offset in range(0, length, CHUNK):
                amplitude.add(read_piece(store._volume, row, offset, min(CHUNK, length - offset)))
        except Exception:
            store._volume.remove(pack)
            raise
        store._log.confirm(replace(row, peak=amplitude.span))
        return sequence

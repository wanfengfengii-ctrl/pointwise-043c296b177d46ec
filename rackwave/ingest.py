from .entry import Entry
from .geometry import check_key, check_size
from .pack import append_wave, new_pack


class Ingest:
    def __init__(self, volume, log):
        self.volume = volume
        self.log = log
        self.active = None

    def put(self, key, chunks, size):
        check_key(key)
        check_size(size)
        if self.active is None:
            self.active = new_pack()
        start, peak = append_wave(self.volume, self.active, chunks, size)
        sequence = self.log.sequence + 1
        self.log.confirm(Entry(key, sequence, self.active, start, size, peak))
        return sequence

    def mark_flushed(self):
        self.active = None
        self.log.mark_flushed()

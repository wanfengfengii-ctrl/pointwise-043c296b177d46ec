from threading import Lock, RLock

from .budget import PayloadVolume
from .compact import compact
from .cursor import ReadPoint
from .flush import flush
from .geometry import DEFAULT_CAPACITY, check_key
from .ingest import Ingest
from .layout import Layout
from .pack import read_piece
from .recovery import recover
from .splice import splice
from .visible import range_at_head
from .withdrawal import Withdrawals, finish_active, withdraw


class Store:
    def __init__(self, directory, capacity=DEFAULT_CAPACITY, *, compact_short_write=None,
                 withdraw_short_write=None, withdraw_cleanup=None, compact_published=None):
        self._state = Lock()
        self._maintenance = RLock()
        self._closed = False
        self._layout = Layout(directory)
        self._volume = PayloadVolume(self._layout.packs, capacity)
        self._catalog, self._runs, self._log, self._shift = recover(
            self._layout, self._volume)
        self._ingest = Ingest(self._volume, self._log)
        self._points = {}
        self._locations = {}
        self._withdrawals = Withdrawals(self._layout.root / 'withdraw.log')
        self._compact_short_write = compact_short_write
        self._compact_published = compact_published
        self._withdraw_short_write = withdraw_short_write
        self._withdraw_cleanup = withdraw_cleanup
        finish_active(self)

    def _ensure_open(self):
        if self._closed:
            raise RuntimeError('recording store closed')

    def put(self, key, chunks, size):
        with self._state:
            self._ensure_open()
            return self._ingest.put(key, chunks, size)

    def splice(self, key, first, removed, chunks, size):
        return splice(self, key, first, removed, chunks, size)

    def flush(self):
        return flush(self)

    def _read_pinned(self, entry, offset, count):
        with self._state:
            if self._withdrawals.hidden(entry):
                return None
            current = self._locations.get(entry.sequence, entry)
            return read_piece(self._volume, current, offset, count)

    def _release_point(self, token):
        with self._state:
            self._points.pop(token, None)

    def snapshot(self, lower=None, upper=None):
        for bound in (lower, upper):
            if bound is not None:
                check_key(bound)
        with self._state:
            self._ensure_open()
            head = range_at_head(self._runs, self._log.pending, lower, upper)
            entries = tuple(item for item in head if not self._withdrawals.hidden(item))
            token = object()
            self._points[token] = entries
            return ReadPoint(self._read_pinned, entries, lambda: self._release_point(token))

    def compact(self, pause=None):
        return compact(self, pause)

    def withdraw(self, key, through, pause=None):
        return withdraw(self, key, through, pause)

    def payload_usage(self):
        return self._volume.usage()

    def close(self):
        with self._maintenance, self._state:
            self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

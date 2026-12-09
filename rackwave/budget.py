import os
from contextlib import contextmanager
from threading import RLock

from .durability import sync_directory
from .errors import VolumeFull
from .stream import write_all


class PayloadVolume:
    def __init__(self, directory, limit):
        if not isinstance(limit, int) or limit < 0:
            raise ValueError('invalid payload capacity')
        self.directory = directory
        self.limit = limit
        self._lock = RLock()
        self._files = set()
        self._peak = self._length()

    def _length(self):
        found = {}
        for path in self.directory.iterdir():
            stat = path.stat()
            found[stat.st_dev, stat.st_ino] = stat.st_size
        for file in self._files:
            stat = os.fstat(file.fileno())
            found[stat.st_dev, stat.st_ino] = stat.st_size
        return sum(found.values())

    @contextmanager
    def open(self, name, mode):
        with self._lock:
            file = (self.directory / name).open(mode, buffering=0)
            self._files.add(file)
        try:
            yield file
        finally:
            with self._lock:
                self._files.remove(file)
                file.close()

    def write(self, file, data):
        with self._lock:
            size = os.fstat(file.fileno()).st_size
            growth = max(0, file.tell() + len(data) - size)
            if self._length() + growth > self.limit:
                raise VolumeFull(f'payload capacity {self.limit} exceeded')
            try:
                write_all(file, data)
            finally:
                self._peak = max(self._peak, self._length())

    def remove(self, name):
        with self._lock:
            (self.directory / name).unlink(missing_ok=True)
            sync_directory(self.directory)

    def names(self):
        with self._lock:
            return {path.name for path in self.directory.iterdir()}

    def usage(self):
        with self._lock:
            size = self._length()
            self._peak = max(self._peak, size)
            return size, self._peak

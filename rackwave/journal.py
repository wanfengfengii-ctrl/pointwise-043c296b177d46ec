import os

from .durability import create_file, sync_file
from .framing import frame, scan
from .stream import write_all


class Journal:
    def __init__(self, path):
        self.path = path
        if not path.exists():
            create_file(path, b'')

    def recover(self):
        with self.path.open('r+b', buffering=0) as file:
            records, end = scan(file)
            if end < os.fstat(file.fileno()).st_size:
                file.truncate(end)
                sync_file(file)
            return records

    def append(self, document, short_write=None):
        data = frame(document)
        with self.path.open('ab', buffering=0) as file:
            if short_write is not None:
                start = os.fstat(file.fileno()).st_size
                prefix = data[:len(data) // 2]
                write_all(file, prefix)
                sync_file(file)
                short_write(start, len(prefix), len(data))
                raise InterruptedError('fault callback returned after a short journal write')
            write_all(file, data)
            sync_file(file)

from pathlib import Path

from .durability import ensure_directory


class Layout:
    def __init__(self, directory):
        self.root = Path(directory)
        self.packs = self.root / 'packs'
        self.runs = self.root / 'runs'
        self.catalog = self.root / 'catalog.log'
        self.wal = self.root / 'wal.log'
        self.shift = self.root / 'shift.log'
        for path in (self.root, self.packs, self.runs):
            ensure_directory(path)

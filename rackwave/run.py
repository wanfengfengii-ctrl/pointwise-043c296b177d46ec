import json
import os
from dataclasses import dataclass
from uuid import uuid4

from .durability import create_file, sync_directory
from .entry import Entry


@dataclass(frozen=True)
class Run:
    name: str
    entries: tuple

    @classmethod
    def load(cls, directory, name):
        with (directory / name).open('rb') as file:
            return cls(name, tuple(Entry.decode(item) for item in json.load(file)))

    @classmethod
    def write(cls, directory, entries):
        rows = tuple(sorted(entries, key=lambda item: (item.key, item.sequence)))
        name = uuid4().hex + '.idx'
        data = json.dumps([item.encode() for item in rows], separators=(',', ':')).encode('utf-8')
        create_file(directory / name, data)
        return cls(name, rows)

    def rewrite(self, directory, entries):
        """Atomically replace this run's index under the same file name."""
        rows = tuple(sorted(entries, key=lambda item: (item.key, item.sequence)))
        data = json.dumps([item.encode() for item in rows], separators=(',', ':')).encode('utf-8')
        target = directory / self.name
        temporary = directory / (uuid4().hex + '.idx.tmp')
        create_file(temporary, data)
        os.replace(temporary, target)
        sync_directory(directory)
        return Run(self.name, rows)

    def remove(self, directory):
        (directory / self.name).unlink(missing_ok=True)
        sync_directory(directory)

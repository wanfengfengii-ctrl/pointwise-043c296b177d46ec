from .entry import Entry
from .journal import Journal


class WriteAhead:
    def __init__(self, path, through):
        self.journal = Journal(path)
        self.pending = []
        self.sequence = through
        for record in self.journal.recover():
            item = Entry.decode(record)
            if item.sequence > through:
                self.pending.append(item)
                self.sequence = max(self.sequence, item.sequence)

    def confirm(self, item):
        self.journal.append(item.encode())
        self.pending.append(item)
        self.sequence = item.sequence

    def mark_flushed(self):
        self.pending.clear()

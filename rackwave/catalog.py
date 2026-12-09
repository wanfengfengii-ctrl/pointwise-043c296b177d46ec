from dataclasses import dataclass

from .journal import Journal


@dataclass(frozen=True)
class Revision:
    runs: tuple = ()
    through: int = 0


class Catalog:
    def __init__(self, path):
        self.journal = Journal(path)
        records = self.journal.recover()
        self.head = Revision()
        if records:
            last = records[-1]
            self.head = Revision(tuple(last['runs']), last['through'])

    def publish(self, names, through, short_write=None):
        proposal = Revision(tuple(names), through)
        self.journal.append({'runs': proposal.runs, 'through': proposal.through}, short_write)
        self.head = proposal

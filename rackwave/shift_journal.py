from dataclasses import replace

from .durability import sync_file
from .entry import Source
from .journal import Journal


class ShiftJournal:
    """Durable record of in-place pack shifts made during compaction.

    A shift moves live byte ranges to lower offsets inside the same pack.
    Persisting the translation before catalog publication lets a reopen roll
    the still-published run indexes forward so confirmed recordings stay
    readable even if the process stops between the shift and publication.
    """

    def __init__(self, path):
        self.journal = Journal(path)
        self.intents = self.journal.recover()

    def append(self, intent):
        self.journal.append(intent)
        self.intents.append(intent)

    def roll_forward(self, layout, runs):
        """Apply any persisted translations to the run indexes on disk."""
        if not self.intents:
            return
        moves = {}
        for intent in self.intents:
            pack_moves = moves.setdefault(intent['pack'], {})
            for old_start, new_start, size in intent['moves']:
                pack_moves[(old_start, size)] = new_start

        for run in runs:
            rewritten = []
            changed = False
            for entry in run.entries:
                relocated = tuple(
                    Source(source.pack,
                           moves.get(source.pack, {}).get(
                               (source.start, source.size), source.start),
                           source.size)
                    for source in entry.segments)
                if all(new.start == old.start
                       for new, old in zip(relocated, entry.segments)):
                    rewritten.append(entry)
                    continue
                changed = True
                if entry.ranges:
                    rewritten.append(_replace_sources(entry, relocated))
                else:
                    rewritten.append(_replace_start(entry, relocated[0].start))
            if changed:
                run.rewrite(layout.runs, tuple(rewritten))
        self.discard()
        for temporary in layout.runs.glob('*.idx.tmp'):
            temporary.unlink(missing_ok=True)

    def discard(self):
        path = self.journal.path
        if path.exists():
            with path.open('r+b', buffering=0) as file:
                file.truncate(0)
                sync_file(file)
        self.intents = []


def _replace_sources(entry, ranges):
    head = ranges[0]
    return replace(entry, pack=head.pack, start=head.start, ranges=ranges)


def _replace_start(entry, start):
    return replace(entry, start=start)

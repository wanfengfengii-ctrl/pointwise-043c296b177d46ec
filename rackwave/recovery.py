from .catalog import Catalog
from .durability import sync_directory
from .run import Run
from .shift_journal import ShiftJournal
from .visible import sealed_entries
from .wal import WriteAhead


def recover(layout, volume):
    catalog = Catalog(layout.catalog)
    runs = tuple(Run.load(layout.runs, name) for name in catalog.head.runs)
    shift = ShiftJournal(layout.shift)
    if shift.intents:
        shift.roll_forward(layout, runs)
        runs = tuple(Run.load(layout.runs, name) for name in catalog.head.runs)
    log = WriteAhead(layout.wal, catalog.head.through)
    packs = set()
    for item in log.pending:
        packs.add(item.pack)
        packs.update(source.pack for source in item.segments)
    for item in sealed_entries(runs):
        packs.add(item.pack)
        packs.update(source.pack for source in item.segments)
    for name in volume.names() - packs:
        volume.remove(name)
    known_indices = set(catalog.head.runs)
    for file in layout.runs.glob('*.idx'):
        if file.name not in known_indices:
            file.unlink()
    sync_directory(layout.runs)
    return catalog, runs, log, shift

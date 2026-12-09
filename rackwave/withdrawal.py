from .compact import compact
from .geometry import check_key
from .journal import Journal
from .pack import copy_pack
from .run import Run
from .visible import sealed_entries


class Withdrawals:
    def __init__(self, path):
        self.journal = Journal(path)
        self.completed = set()
        self.fences = {}
        self.active = None
        for phase, key, through in self.journal.recover():
            receipt = (key, through)
            if phase == 'request':
                self.active = receipt
            elif phase == 'complete':
                self._remember(receipt)
                if self.active == receipt:
                    self.active = None

    def _remember(self, receipt):
        key, through = receipt
        self.completed.add(receipt)
        self.fences[key] = max(through, self.fences.get(key, 0))

    def hidden(self, entry):
        if entry.sequence <= self.fences.get(entry.key, 0):
            return True
        return (self.active is not None and entry.key == self.active[0]
                and entry.sequence <= self.active[1])

    def begin(self, receipt, short_write):
        self.journal.append(('request', *receipt), short_write)
        self.active = receipt

    def finish(self, receipt):
        self.journal.append(('complete', *receipt))
        self._remember(receipt)
        self.active = None


def clean_flat_pack(store, name):
    with store._state:
        inputs = store._runs
        rows = tuple(sealed_entries(inputs))
        touched = [row for row in rows if row.pack == name]
        survivors = [row for row in touched if not store._withdrawals.hidden(row)]

    written_pack = None
    moved = []
    try:
        if survivors:
            written_pack, moved = copy_pack(store._volume, survivors)
        retained = [row for row in rows if row.pack != name]
        retained.extend(moved)
        output = Run.write(store._layout.runs, retained) if retained else None
    except Exception:
        if written_pack is not None:
            store._volume.remove(written_pack)
        raise

    with store._state:
        store._catalog.publish((output.name,) if output else (), store._catalog.head.through)
        store._runs = (output,) if output else ()
        for row in touched:
            store._locations.pop(row.sequence, None)
        store._locations.update((row.sequence, row) for row in moved)
    store._volume.remove(name)
    for run in inputs:
        run.remove(store._layout.runs)


def finish_active(store, cleaned=None):
    with store._maintenance:
        with store._state:
            records = store._withdrawals
            receipt = records.active
            if receipt is None:
                return
            rows = tuple(sealed_entries(store._runs))
            edited = any(row.ranges for row in (*rows, *store._log.pending))
            touched = tuple(dict.fromkeys(row.pack for row in rows if records.hidden(row)))
        if edited:
            compact(store, cleaned=cleaned)
        else:
            for name in touched:
                clean_flat_pack(store, name)
                if cleaned is not None:
                    cleaned()
        with store._state:
            records.finish(receipt)


def withdraw(store, key, through, pause=None):
    check_key(key)
    receipt = (key, through)
    records = store._withdrawals
    with store._maintenance:
        with store._state:
            store._ensure_open()
            if type(through) is not int or not 1 <= through <= store._log.sequence:
                raise ValueError('invalid withdrawal confirmation bound')
            if receipt in records.completed:
                return receipt
        if records.active is not None:
            finish_active(store)
            if receipt in records.completed:
                return receipt
        store.flush()
        with store._state:
            records.begin(receipt, store._withdraw_short_write)
        if pause is not None:
            pause()
        finish_active(store, store._withdraw_cleanup)
        return receipt

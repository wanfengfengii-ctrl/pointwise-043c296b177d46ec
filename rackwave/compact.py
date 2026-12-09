from dataclasses import replace

from .entry import Entry
from .pack import compact_packs, copy_pack
from .run import Run
from .visible import latest, sealed_entries


def copy_edited_rows(volume, selected, created_packs):
    """Conservative rewrite while read points may still hold old rows.

    Only the fragments a row owns in its head pack are copied to a small new
    pack; fragments in other packs keep referencing those packs, which remain
    protected by the retention set.
    """
    rows = []
    for row in selected:
        owned = [Entry(row.key, row.sequence, source.pack, source.start, source.size, row.peak)
                 for source in row.ranges if source.pack == row.pack]
        if not owned:
            rows.append(row)
            continue
        name, moved = copy_pack(volume, owned)
        created_packs.append(name)
        replacements = iter(piece.segments[0] for piece in moved)
        sources = tuple(next(replacements) if source.pack == row.pack else source for source in row.ranges)
        rows.append(replace(row, pack=name, start=0, ranges=sources))
    return rows


def compact(store, pause=None, *, cleaned=None):
    with store._maintenance:
        with store._state:
            store._ensure_open()
            inputs = store._runs
            if not inputs:
                return None
            sealed = tuple(sealed_entries(inputs))
            old_packs = set()
            for item in sealed:
                old_packs.add(item.pack)
                old_packs.update(source.pack for source in item.segments)
            old_packs = tuple(dict.fromkeys(old_packs))
            head = latest(inputs, store._log.pending)
            keep = {item.sequence for item in head.values() if not store._withdrawals.hidden(item)}
            for point in store._points.values():
                keep.update(item.sequence for item in point if not store._withdrawals.hidden(item))
            selected = [item for item in sealed if item.sequence in keep]
            edited = any(item.ranges for item in sealed) or any(item.ranges for item in store._log.pending)
            pinned = bool(store._points)

        output = None
        created_packs = []
        rows = ()
        try:
            if selected:
                if edited and pinned:
                    rows = copy_edited_rows(store._volume, selected, created_packs)
                elif edited:
                    # No read point keeps an old version alive: dead tails
                    # inside existing packs can be reclaimed in place.
                    rows = compact_packs(store._volume, selected,
                                         tuple(store._log.pending),
                                         store._shift)
                else:
                    name, rows = copy_pack(store._volume, selected)
                    created_packs.append(name)
                output = Run.write(store._layout.runs, rows)
            if pause is not None:
                pause()
        except Exception:
            if output is not None:
                output.remove(store._layout.runs)
            for name in created_packs:
                store._volume.remove(name)
            raise

        with store._state:
            names = (output.name,) if output is not None else ()
            store._catalog.publish(names, store._catalog.head.through, store._compact_short_write)
            if store._compact_published is not None:
                store._compact_published()
            store._runs = (output,) if output is not None else ()
            for item in sealed:
                store._locations.pop(item.sequence, None)
            store._locations.update((item.sequence, item) for item in rows)
            store._shift.discard()
            kept_packs = {item.pack for item in store._log.pending}
            kept_packs.update(source.pack for item in store._log.pending
                              for source in item.segments)
            for item in rows:
                kept_packs.add(item.pack)
                kept_packs.update(source.pack for source in item.segments)

        for name in old_packs:
            if name not in kept_packs:
                store._volume.remove(name)
                if cleaned is not None:
                    cleaned()
        for run in inputs:
            run.remove(store._layout.runs)
        return output.name if output is not None else None

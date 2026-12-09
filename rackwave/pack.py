from uuid import uuid4

from .durability import sync_directory, sync_file
from .entry import Entry, Source
from .errors import PayloadUnavailable
from .geometry import CHUNK, check_chunk
from .metrics import Amplitude
from .stream import read_up_to


def new_pack():
    return uuid4().hex + '.pack'


def append_wave(volume, name, chunks, size):
    amplitude = Amplitude()
    written = 0
    with volume.open(name, 'a+b') as file:
        file.seek(0, 2)
        start = file.tell()
        try:
            for data in chunks:
                check_chunk(data)
                if written + len(data) > size:
                    raise ValueError('recording exceeds its declared length')
                amplitude.add(data)
                volume.write(file, data)
                written += len(data)
            if written != size:
                raise ValueError('recording ended before its declared length')
        except Exception:
            file.truncate(start)
            raise
        sync_file(file)
    sync_directory(volume.directory)
    return start, amplitude.span


def take(file, count, entry):
    data = read_up_to(file, count)
    if len(data) != count:
        raise PayloadUnavailable(f'{entry.key}@{entry.sequence}: short payload')
    return data


def read_piece(volume, entry, offset, count):
    parts = []
    remaining = count
    for source in entry.segments:
        if offset >= source.size:
            offset -= source.size
            continue
        length = min(remaining, source.size - offset)
        try:
            with volume.open(source.pack, 'rb') as file:
                file.seek(source.start + offset)
                parts.append(take(file, length, entry))
        except FileNotFoundError as error:
            raise PayloadUnavailable(f'{entry.key}@{entry.sequence}: missing {source.pack} at byte {source.start + offset}') from error
        remaining -= length
        if not remaining:
            return b''.join(parts)
        offset = 0
    raise PayloadUnavailable(f'{entry.key}@{entry.sequence}: incomplete payload range')


def copy_pack(volume, entries):
    name = new_pack()
    result = []
    try:
        with volume.open(name, 'xb') as output:
            for entry in entries:
                result.append(entry.in_pack(name, output.tell()))
                with volume.open(entry.pack, 'rb') as source:
                    source.seek(entry.start)
                    remaining = entry.size
                    while remaining:
                        count = min(CHUNK, remaining)
                        volume.write(output, take(source, count, entry))
                        remaining -= count
            sync_file(output)
        sync_directory(volume.directory)
    except Exception:
        volume.remove(name)
        raise
    return name, result


def _copy_ranges(volume, name, output, row, sources):
    """Copy the listed sources of one row into output, returning new Sources."""
    ranges = []
    for source in sources:
        start = output.tell()
        with volume.open(source.pack, 'rb') as stream:
            stream.seek(source.start)
            remaining = source.size
            while remaining:
                count = min(CHUNK, remaining)
                volume.write(output, take(stream, count, row))
                remaining -= count
        ranges.append(Source(name, start, source.size))
    return ranges


def _shift_pack(volume, pack, sources, journal=None):
    """Pack the live ranges of one file downward in place.

    The ranges are already stored in ascending offsets, so moving each one to
    the current write cursor only ever shifts bytes to lower offsets; reading
    ahead of the cursor preserves the not-yet-moved bytes without any extra
    payload file.  Used when a shadow copy would not fit the volume budget.
    Every range is verified readable before the file is mutated so a short
    payload aborts before corrupting the still-published pack.  When a journal
    is supplied, the offset translation is persisted first so a stop before the
    new run publishes can be rolled forward on reopen.
    """
    for source in sources:
        with volume.open(pack, 'rb') as file:
            file.seek(source.start)
            if len(read_up_to(file, source.size)) != source.size:
                raise PayloadUnavailable(f'{pack}: short payload at {source.start}')
    ordered = sorted(sources, key=lambda source: source.start)
    remap = []
    with volume.open(pack, 'r+b') as file:
        cursor = 0
        for source in ordered:
            if source.start == cursor:
                remap.append(Source(pack, cursor, source.size))
                cursor += source.size
                continue
            remaining = source.size
            while remaining:
                count = min(CHUNK, remaining)
                file.seek(source.start + (source.size - remaining))
                block = read_up_to(file, count)
                if len(block) != count:
                    raise PayloadUnavailable(f'{pack}: short payload at {source.start}')
                file.seek(cursor)
                volume.write(file, block)
                cursor += count
                remaining -= count
            remap.append(Source(pack, cursor - source.size, source.size))
        file.truncate(cursor)
        sync_file(file)
    sync_directory(volume.directory)
    translation = {(source.start, source.size): moved
                   for source, moved in zip(ordered, remap)
                   if source.start != moved.start}
    if journal is not None and translation:
        journal.append({
            'pack': pack,
            'moves': [[old[0], moved.start, old[1]]
                      for old, moved in translation.items()],
        })
    return translation


def compact_packs(volume, rows, pending=(), journal=None):
    """Reclaim dead tails inside packs when no read point pins them.

    A pack whose live bytes fit in a fresh shadow within the volume budget is
    copied non-destructively (the old pack is untouched until the new run is
    published, preserving crash recovery); larger packs are compacted in
    place, recording the offset translation in ``journal`` when one is given.
    Packs still referenced by pending (unflushed) entries are never mutated.
    Small packs go first so the shadows they reclaim pay for later ones,
    keeping the peak payload within the budget.
    """
    referenced = {}
    for row in rows:
        for source in row.segments:
            referenced.setdefault(source.pack, []).append(source)
    # Pending (unflushed) entries keep their packs live: never shift or shadow
    # them here, since a flush still needs the original byte ranges.
    protected = {source.pack for item in pending for source in item.segments}
    protected.update(item.pack for item in pending)
    live_size = {pack: sum(source.size for source in sources)
                 for pack, sources in referenced.items()}
    order = sorted(referenced, key=lambda pack: live_size[pack])
    # (sequence, original source index) -> relocated source
    remap = {}
    shadows = []
    try:
        for pack in order:
            unique = {(source.start, source.size): source
                      for source in referenced[pack]}.values()
            sources = sorted(unique, key=lambda source: source.start)
            current, _ = volume.usage()
            if pack not in protected and current + live_size[pack] > volume.limit:
                translation = _shift_pack(volume, pack, sources, journal)
                for row in rows:
                    for index, source in enumerate(row.segments):
                        if source.pack == pack:
                            remap[(row.sequence, index)] = translation.get(
                                (source.start, source.size), source)
                continue

            shadow = new_pack()
            shadows.append(shadow)
            with volume.open(shadow, 'xb') as output:
                for row in rows:
                    indexes = [index for index, source in enumerate(row.segments)
                               if source.pack == pack]
                    if not indexes:
                        continue
                    relocated = _copy_ranges(
                        volume, shadow, output, row,
                        [row.segments[index] for index in indexes])
                    for index, source in zip(indexes, relocated):
                        remap[(row.sequence, index)] = source
                sync_file(output)
            sync_directory(volume.directory)
    except Exception:
        for shadow in shadows:
            volume.remove(shadow)
        raise

    result = []
    for row in rows:
        if not row.ranges:
            source = remap[(row.sequence, 0)]
            result.append(Entry(row.key, row.sequence, source.pack,
                                source.start, row.size, row.peak))
            continue
        ranges = tuple(remap.get((row.sequence, index), source)
                       for index, source in enumerate(row.segments))
        result.append(Entry(row.key, row.sequence, ranges[0].pack, 0,
                            row.size, row.peak, ranges))
    return result

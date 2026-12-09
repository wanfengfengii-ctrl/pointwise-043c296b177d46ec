from uuid import uuid4

from .durability import sync_directory, sync_file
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

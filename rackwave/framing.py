import json
import struct
import zlib

from .errors import BadRecord
from .stream import read_up_to

HEADER = struct.Struct('<II')
MAX_RECORD = 8 << 20


def frame(document):
    body = json.dumps(document, separators=(',', ':')).encode('utf-8')
    if len(body) > MAX_RECORD:
        raise ValueError('record is too large')
    return HEADER.pack(len(body), zlib.crc32(body)) + body


def scan(file):
    records = []
    end = 0
    while True:
        header = read_up_to(file, HEADER.size)
        if len(header) < HEADER.size:
            return records, end
        size, crc = HEADER.unpack(header)
        if not 0 < size <= MAX_RECORD:
            raise BadRecord(f'invalid record size at {end}')
        body = read_up_to(file, size)
        if len(body) < size:
            return records, end
        if zlib.crc32(body) != crc:
            raise BadRecord(f'bad record checksum at {end}')
        records.append(json.loads(body))
        end = file.tell()

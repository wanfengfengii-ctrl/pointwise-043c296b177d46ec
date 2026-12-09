MIB = 1 << 20
CHUNK = 64 << 10
SAMPLE_BYTES = 2
DEFAULT_CAPACITY = 384 * MIB


def check_key(key):
    if not isinstance(key, str) or not key or '\0' in key or len(key.encode('utf-8')) > 128:
        raise ValueError('expected a nonempty key of at most 128 UTF-8 bytes')


def check_size(size):
    if not isinstance(size, int) or size < SAMPLE_BYTES or size % SAMPLE_BYTES:
        raise ValueError('expected a positive integral number of samples')


def check_chunk(data):
    if not isinstance(data, bytes) or not data or len(data) > CHUNK or len(data) % SAMPLE_BYTES:
        raise ValueError('expected aligned nonempty bytes of at most 64 KiB')

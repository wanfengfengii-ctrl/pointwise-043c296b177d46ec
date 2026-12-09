def write_all(file, data):
    remaining = memoryview(data)
    while remaining:
        count = file.write(remaining)
        if not count:
            raise OSError('binary write made no progress')
        remaining = remaining[count:]


def read_up_to(file, count):
    result = file.read(count)
    if len(result) == count or not result:
        return result
    parts = [result]
    remaining = count - len(result)
    while remaining:
        part = file.read(remaining)
        if not part:
            break
        parts.append(part)
        remaining -= len(part)
    return b''.join(parts)

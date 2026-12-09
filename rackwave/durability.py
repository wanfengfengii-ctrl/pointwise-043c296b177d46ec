import errno
import os
import sys

from .stream import write_all


def sync_file(file):
    file.flush()
    os.fsync(file.fileno())


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        try:
            os.fsync(fd)
        except OSError as error:
            if sys.platform != 'darwin' or error.errno not in (errno.EINVAL, errno.ENOTSUP):
                raise
    finally:
        os.close(fd)


def ensure_directory(path):
    try:
        path.mkdir()
    except FileExistsError:
        if not path.is_dir():
            raise
    else:
        sync_directory(path.parent)


def create_file(path, data):
    with path.open('xb', buffering=0) as file:
        write_all(file, data)
        sync_file(file)
    sync_directory(path.parent)

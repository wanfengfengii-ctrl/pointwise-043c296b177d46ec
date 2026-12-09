import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import resource
import selectors
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event

from rackwave import PayloadUnavailable, Store, VolumeFull
from rackwave.geometry import CHUNK, MIB
from shift_sample import DURING, EARLY, LATER, OLD_PACKS, OLD_RANGE, PEAK, add, expected, seed, visible

MARKER = 'WAVE_REPLACEMENT_INCOMPLETE'
WAIT = 120


class BusinessFailure(AssertionError):
    pass


def require(condition, message):
    if not condition:
        raise BusinessFailure(message)


def wait(event, stage):
    if not event.wait(WAIT):
        raise RuntimeError(f'fixture timed out at {stage}')


def rss_peak():
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return value if sys.platform == 'darwin' else value * 1024


def consume(point, row, size, start=0, stop=None):
    key, tag = row
    stop = size if stop is None else stop
    offset = start
    while offset < stop:
        limit = min(CHUNK, stop - offset)
        piece = point.read(limit)
        require(piece is not None, f'missing {key} at byte {offset}')
        require((piece.key, piece.offset) == (key, offset), f'expected {key} at {offset}, saw {piece.key} at {piece.offset}')
        count = len(piece.data)
        require(0 < count <= limit and count % 2 == 0, f'invalid piece length for {key} at {offset}')
        require(piece.data == expected(tag, offset, count), f'wrong original bytes for {key} at {offset}')
        require(piece.peak_to_peak == PEAK, f'wrong peak-to-peak for {key}')
        require(piece.last == (offset + count == size), f'wrong block end for {key}')
        offset += count


def scan(point, rows, size):
    for row in rows:
        consume(point, row, size)
    finish(point)


def finish(point):
    require(point.read() is None, 'unexpected extra recording')


def check_head(store, rows, size):
    with store.snapshot() as point:
        scan(point, rows, size)


def live(root):
    baseline_rss = rss_peak()
    size = 16 * MIB
    half = size // 2
    half_read, resume = Event(), Event()
    parked, release = Event(), Event()
    problems = []

    def paused_compaction():
        parked.set()
        wait(release, 'release of compaction')

    def read_old(point):
        with point:
            consume(point, OLD_RANGE[0], size, stop=half)
            half_read.set()
            wait(resume, 'release of half-read point')
            consume(point, OLD_RANGE[0], size, start=half)
            scan(point, OLD_RANGE[1:], size)

    def capture(label, operation):
        try:
            operation()
        except (BusinessFailure, PayloadUnavailable, VolumeFull) as error:
            problems.append(f'{label}: {error}')

    with Store(root) as store, ThreadPoolExecutor(max_workers=2) as workers:
        seed(store, size)
        actual_packs = sorted(path.stat().st_size for path in (root / 'packs').iterdir())
        if actual_packs != [96 * MIB, 96 * MIB]:
            raise RuntimeError(f'wrong initial fixture packs: {actual_packs}')
        old_job = workers.submit(read_old, store.snapshot('A', 'D'))
        try:
            wait(half_read, 'first half of A')
            add(store, EARLY, size)
            compact_job = workers.submit(store.compact, paused_compaction)
            wait(parked, 'compaction pause')
            add(store, DURING, size)
            with store.snapshot() as second:
                release.set()
                compact_job.result(timeout=WAIT)
                add(store, LATER, size)
                committed_before_resume = True
                capture('second read point', lambda: scan(second, visible(*OLD_PACKS, EARLY, DURING), size))
        finally:
            release.set()
            resume.set()
        capture('half-read original point', lambda: old_job.result(timeout=WAIT))
        capture('latest query', lambda: check_head(store, visible(*OLD_PACKS, EARLY, DURING, LATER), size))
        _, volume_peak = store.payload_usage()
    rss_change = rss_peak() - baseline_rss
    print(f'live: later blocks committed before resume={committed_before_resume} payload_peak={volume_peak} rss_increase={rss_change}', flush=True)
    require(volume_peak <= 384 * MIB, f'payload peak {volume_peak} exceeds 384 MiB')
    require(rss_change <= 32 * MIB, f'RSS increase {rss_change} exceeds 32 MiB')
    if problems:
        raise BusinessFailure(' | '.join(problems))
    print('live: original, intervening and latest recordings verified', flush=True)


def crash_worker(root):
    blocker = Event()

    def short_write(start, prefix, full):
        print(f'TORN {start} {prefix} {full}', flush=True)
        blocker.wait()

    with Store(root, compact_short_write=short_write) as store:
        store.compact()
    raise RuntimeError('short catalog hook did not run')


def interrupt(root):
    log = root / 'catalog.log'
    before = log.stat().st_size
    argv = [sys.executable, '-B', str(Path(__file__).resolve()), '--case', 'worker', str(root)]
    with subprocess.Popen(argv, stdout=subprocess.PIPE) as child:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout, selectors.EVENT_READ)
                if not selector.select(WAIT):
                    raise RuntimeError('no short-write checkpoint from worker')
                line = child.stdout.readline().decode('ascii').split()
            if len(line) != 4 or line[0] != 'TORN':
                raise RuntimeError(f'wrong short-write checkpoint: {line!r}')
            start, prefix, full = map(int, line[1:])
            if not (start == before and 0 < prefix < full and log.stat().st_size == start + prefix):
                raise RuntimeError('short-write checkpoint did not match the catalog file')
            child.kill()
            status = child.wait(timeout=WAIT)
            if status != -signal.SIGKILL:
                raise RuntimeError(f'worker exited with {status}, expected SIGKILL')
        finally:
            if child.poll() is None:
                child.kill()
    print(f'crash: catalog start={start} prefix={prefix}/{full} child_status={status}', flush=True)


def crash(root, size=16 * MIB):
    with Store(root) as store:
        seed(store, size)
        add(store, EARLY, size)
    interrupt(root)
    with Store(root) as store:
        check_head(store, visible(*OLD_PACKS, EARLY), size)
        store.compact()
        later = (('Z', 31),)
        add(store, later, size)
        store.flush()
    with Store(root) as store:
        check_head(store, visible(*OLD_PACKS, EARLY, later), size)
    print('crash: confirmed recordings, next compaction and subsequent reopen verified', flush=True)


def demo(root):
    with Store(root) as store:
        store.put('load', (b'\xfb\xff\x07\x00',), 4)
        store.flush()
        store.compact()
    with Store(root) as store, store.snapshot() as point:
        piece = point.read()
        require(piece.key == 'load' and piece.peak_to_peak == 12, 'incorrect demo reading')
        print(f'reopened key={piece.key} original_bytes={piece.data.hex()} peak_to_peak={piece.peak_to_peak}')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--case', choices=('all', 'live', 'crash', 'demo', 'worker'), default='all')
    parser.add_argument('directory', nargs='?', type=Path)
    args = parser.parse_args()
    if args.case == 'worker':
        if args.directory is None:
            parser.error('worker requires an existing recording directory')
        crash_worker(args.directory)
        return 2
    cases = {'live': live, 'crash': crash, 'demo': demo}
    names = ('live', 'crash') if args.case == 'all' else (args.case,)
    mismatches = []
    infrastructure = []
    for name in names:
        try:
            with TemporaryDirectory(prefix=f'rackwave-{name}-') as directory:
                cases[name](Path(directory))
        except (BusinessFailure, PayloadUnavailable, VolumeFull) as error:
            mismatches.append(f'{name}: {error}')
        except Exception as error:
            infrastructure.append(f'{name}: {type(error).__name__}: {error}')
    if infrastructure:
        print('FIXTURE_ERROR ' + ' | '.join(infrastructure), file=sys.stderr)
        for mismatch in mismatches:
            print(mismatch, file=sys.stderr)
        return 2
    if mismatches:
        print(MARKER + ' ' + ' | '.join(mismatches), flush=True)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())

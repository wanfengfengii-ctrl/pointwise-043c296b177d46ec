import argparse
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from pathlib import Path
import selectors
import signal
from struct import pack
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event

from incident import BusinessFailure, WAIT, require, rss_peak, wait
from rackwave import PayloadUnavailable, Store, VolumeFull
from rackwave.geometry import CHUNK, MIB

MARKER = 'WITHDRAWAL_HANDOFF_FAILED'
CAPACITY = 80 * MIB
SMALL = 256 << 10
PATTERNS = {tag: pack('<hh', -32768, 32767) + f'T{tag:02}WAVEBLOCK'.encode('ascii')
            for tag in (*range(1, 6), *range(11, 15), 31)}
KEPT = tuple((f'B{index}', 10 + index) for index in range(1, 5))
NEW = (('A', 5), *KEPT)
OLD = (('A', 4), *KEPT)


def bytes_at(tag, offset, length):
    pattern = PATTERNS[tag]
    shift = offset % len(pattern)
    copies = (length + shift + len(pattern) - 1) // len(pattern)
    return (pattern * copies)[shift:shift + length]


def record(store, key, tag, size):
    def chunks():
        for offset in range(0, size, CHUNK):
            yield bytes_at(tag, offset, min(CHUNK, size - offset))

    return store.put(key, chunks(), size)


def seed(store, size):
    for index, (other_key, other_tag) in enumerate(KEPT, 1):
        bound = record(store, 'A', index, size)
        record(store, other_key, other_tag, size)
        store.flush()
    return bound


def scan(point, rows, size, *, stop=None):
    observed = []
    for key, tag in rows:
        offset = 0
        end = size if stop is None else stop
        while offset < end:
            limit = min(CHUNK, end - offset)
            piece = point.read(limit)
            require(piece is not None, f'{key} missing at {offset}')
            require((piece.key, piece.offset) == (key, offset),
                    f'expected {key}@{offset}, observed {piece.key}@{piece.offset}')
            if offset == 0:
                observed.append((piece.key, piece.data[:16].hex(), piece.peak_to_peak))
            count = len(piece.data)
            require(0 < count <= limit and count % 2 == 0, f'invalid piece size {count}')
            require(piece.data == bytes_at(tag, offset, count), f'{key} has wrong original bytes at {offset}')
            require(piece.last == (offset + count == size), f'{key} has wrong last flag')
            require(piece.peak_to_peak == 65535, f'{key} has wrong peak-to-peak {piece.peak_to_peak}')
            offset += count
    if stop is None:
        extra = point.read()
        require(extra is None, f'unexpected recording {extra.key if extra else None}')
    return observed


def read_head(store, rows, size):
    with store.snapshot() as point:
        return scan(point, rows, size)


def residues(root):
    counts = {tag: 0 for tag in range(1, 5)}
    for file in (root / 'packs').iterdir():
        with file.open('rb') as source:
            tail = b''
            while chunk := source.read(CHUNK):
                data = tail + chunk
                for tag in counts:
                    counts[tag] += data.count(PATTERNS[tag])
                tail = data[-15:]
    return tuple(counts.values())


def cleared(root):
    counts = residues(root)
    print(f'payload: remaining discarded sample markers={counts}', flush=True)
    require(not any(counts), f'withdrawn bytes still in the payload: {counts}')


class Findings:
    def __init__(self):
        self.problems = []

    def check(self, stage, action):
        try:
            return action()
        except (BusinessFailure, PayloadUnavailable, VolumeFull) as error:
            self.problems.append(f'{stage}: {error}')
            return None

    def finish(self):
        if self.problems:
            raise BusinessFailure(' | '.join(self.problems))


def live(root):
    baseline = rss_peak()
    size = 8 * MIB
    ready, release, entered = Event(), Event(), Event()
    findings = Findings()

    def park():
        ready.set()
        wait(release, 'release of withdrawal cleanup')

    with Store(root, capacity=CAPACITY) as store:
        bound = seed(store, size)
        require(store.payload_usage()[0] == 64 * MIB, 'initial mixed payload size differs')
        with store.snapshot() as old, ThreadPoolExecutor(max_workers=2) as pool:
            scan(old, (('A', 4),), size, stop=size // 2)

            def foreground():
                entered.set()
                sequence = record(store, 'A', 5, size)
                print(f'live: repeat recording confirmed while paused at sequence {sequence}', flush=True)
                require(sequence > bound, 'repeat recording reused an older sequence')
                print(f'live: new point {read_head(store, NEW, size)}', flush=True)
                print(f'live: old point continuation {scan(old, KEPT, size)}', flush=True)

            job = pool.submit(store.withdraw, 'A', bound, park)
            try:
                wait(ready, 'withdrawal pause')
                foreground_job = pool.submit(foreground)
                wait(entered, 'foreground caller')
                try:
                    findings.check('during pause', lambda: foreground_job.result(timeout=30))
                except TimeoutError:
                    findings.problems.append('the foreground could not finish while physical cleanup was paused')
            finally:
                release.set()
            receipt = findings.check('withdrawal completion', lambda: job.result(timeout=WAIT))
            if receipt is not None:
                findings.check('success left payload', lambda: cleared(root))
                findings.check('receipt', lambda: require(receipt == ('A', bound), f'wrong receipt {receipt!r}'))
            _, volume_peak = store.payload_usage()
        increase = rss_peak() - baseline
        print(f'live: payload_peak={volume_peak} rss_increase={increase}', flush=True)
        findings.check('volume', lambda: require(volume_peak <= CAPACITY, f'peak {volume_peak} exceeds 80 MiB'))
        findings.check('memory', lambda: require(increase <= 32 * MIB, f'RSS rose by {increase} bytes'))
    with Store(root, capacity=CAPACITY) as store:
        findings.check('live reopen', lambda: read_head(store, NEW, size))
    findings.finish()


def metadata_sizes(root):
    return {path.name: path.stat().st_size for path in root.iterdir() if path.is_file()}


def worker(root, mode, bound):
    hold = Event()

    def torn(start, prefix, full):
        print(f'TORN {start} {prefix} {full}', flush=True)
        hold.wait()

    def cleaned():
        print('CLEANUP', flush=True)
        hold.wait()

    with Store(root, capacity=CAPACITY, withdraw_short_write=torn if mode == 'short' else None,
               withdraw_cleanup=cleaned if mode == 'partial' else None) as store:
        if mode == 'settled':
            receipt = store.withdraw('A', bound, lambda: record(store, 'A', 5, SMALL))
            require(receipt == ('A', bound), f'wrong receipt {receipt!r}')
            print(f'SETTLED {receipt[0]} {receipt[1]}', flush=True)
            hold.wait()
        else:
            with store.snapshot() as old:
                scan(old, (('A', 4),), SMALL, stop=SMALL // 2)
                store.withdraw('A', bound)
    raise RuntimeError('worker returned outside its interruption checkpoint')


def interrupt(root, mode, bound):
    before_sizes = metadata_sizes(root)
    before_counts = residues(root)
    argv = [sys.executable, '-B', str(Path(__file__).resolve()), '--worker', mode, str(root), str(bound)]
    with subprocess.Popen(argv, stdout=subprocess.PIPE) as child:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout, selectors.EVENT_READ)
                if not selector.select(WAIT):
                    raise RuntimeError(f'no {mode} checkpoint')
                checkpoint = child.stdout.readline().decode('ascii').split()
            if mode == 'short':
                if len(checkpoint) != 4 or checkpoint[0] != 'TORN':
                    raise RuntimeError(f'invalid short-write checkpoint {checkpoint!r}')
                start, prefix, full = map(int, checkpoint[1:])
                after_sizes = metadata_sizes(root)
                if not (0 < prefix < full and any(length == start + prefix and before_sizes.get(name, 0) == start
                                                  for name, length in after_sizes.items())):
                    raise RuntimeError(f'no persisted prefix matching {checkpoint!r}')
            elif mode == 'partial':
                if checkpoint != ['CLEANUP']:
                    raise RuntimeError(f'invalid cleanup checkpoint {checkpoint!r}')
                now = residues(root)
                print(f'partial: actual payload markers at stop={now}, before={before_counts}', flush=True)
                if not (any(a < b for a, b in zip(now, before_counts)) and any(now)):
                    raise RuntimeError('cleanup checkpoint did not expose a partly cleared payload')
            elif checkpoint != ['SETTLED', 'A', str(bound)]:
                raise RuntimeError(f'invalid success checkpoint {checkpoint!r}')
            child.kill()
            status = child.wait(timeout=WAIT)
            if status != -signal.SIGKILL:
                raise RuntimeError(f'worker exited with {status}, expected SIGKILL')
        finally:
            if child.poll() is None:
                child.kill()
    print(f'{mode}: checkpoint={checkpoint} child_status={status}', flush=True)


def crash(root, mode):
    with Store(root, capacity=CAPACITY) as store:
        bound = seed(store, SMALL)
    interrupt(root, mode, bound)
    findings = Findings()
    expected = {'short': OLD, 'partial': KEPT, 'settled': NEW}[mode]
    with Store(root, capacity=CAPACITY) as store:
        if mode != 'short':
            findings.check('cold payload', lambda: cleared(root))
        values = findings.check('cold read', lambda: read_head(store, expected, SMALL))
        print(f'{mode}: recovered point={values}', flush=True)
        if mode != 'short':
            findings.check('repeat after reopen', lambda: require(store.withdraw('A', bound) == ('A', bound),
                                                                  'repeated withdrawal returned a different receipt'))
        record(store, 'Z', 31, SMALL)
        store.flush()
        store.compact()
    with Store(root, capacity=CAPACITY) as store:
        findings.check('second reopen', lambda: read_head(store, (*expected, ('Z', 31)), SMALL))
    findings.finish()


def serial(root):
    with Store(root) as store:
        bound = seed(store, SMALL)
    ledger = root / 'withdraw.log'
    if ledger.exists():
        if ledger.stat().st_size != 0:
            raise RuntimeError('legacy fixture should have no withdrawal activity')
        ledger.unlink()
    with Store(root) as store:
        print(f'legacy point={read_head(store, OLD, SMALL)}', flush=True)
        require(store.withdraw('A', bound) == ('A', bound), 'wrong serial receipt')
        cleared(root)
        read_head(store, KEPT, SMALL)
    with Store(root) as store:
        require(store.withdraw('A', bound) == ('A', bound), 'wrong cold serial receipt')
        print(f'serial point={read_head(store, KEPT, SMALL)}', flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--case', choices=('all', 'live', 'short', 'partial', 'settled', 'serial', 'demo'),
                        default='all')
    parser.add_argument('--worker', nargs=3)
    args = parser.parse_args()
    if args.worker:
        mode, directory, bound = args.worker
        worker(Path(directory), mode, int(bound))
        return 2
    cases = {'all': ('live', 'short', 'partial', 'settled'), 'demo': ('live', 'partial')}
    problems, infrastructure = [], []
    for case in cases.get(args.case, (args.case,)):
        try:
            with TemporaryDirectory(prefix=f'rackwave-withdrawal-{case}-') as directory:
                root = Path(directory)
                if case == 'serial':
                    serial(root)
                elif case == 'live':
                    live(root)
                else:
                    crash(root, case)
        except (BusinessFailure, PayloadUnavailable, VolumeFull) as error:
            problems.append(f'{case}: {error}')
        except Exception as error:
            infrastructure.append(f'{case}: {type(error).__name__}: {error}')
    if infrastructure:
        print('FIXTURE_ERROR ' + ' | '.join(infrastructure + problems), file=sys.stderr)
        return 2
    if problems:
        print(MARKER + ' ' + ' | '.join(problems), flush=True)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())

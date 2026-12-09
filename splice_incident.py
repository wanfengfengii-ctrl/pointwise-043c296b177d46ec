import argparse
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from hashlib import sha256
from pathlib import Path
import selectors
import signal
from struct import pack
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event

from incident import BusinessFailure, WAIT, require
from rackwave import PayloadUnavailable, Store, VolumeFull
from rackwave.framing import scan
from rackwave.geometry import CHUNK, MIB
from splice_sample import P_FIRST, P_REMOVED, Q_FIRST, Q_REMOVED, chunks, span, workload

MARKER = 'SPLICE_SHIFT_MISMATCH'
CAPACITY = 28 * MIB
BUSINESS_ERRORS = (BusinessFailure, PayloadUnavailable, VolumeFull)


class Observations:
    def __init__(self):
        self.issues = []

    def check(self, label, operation):
        try:
            operation()
        except BUSINESS_ERRORS as error:
            issue = f'{label}: {error}'
            self.issues.append(issue)
            print(issue, flush=True)

    def finish(self):
        if self.issues:
            raise BusinessFailure(' | '.join(self.issues))


def put(store, key, raw):
    return store.put(key, chunks(raw), len(raw))


def edit(store, first, removed, raw):
    try:
        return store.splice('A', first, removed, chunks(raw), len(raw))
    except ValueError as error:
        raise BusinessFailure(f'valid splice at {first} rejected: {error}') from error


def consume(point, label, key, raw, *, start=0, stop=None):
    limit = len(raw) if stop is None else stop
    expected_peak = span(raw)
    observed = sha256()
    offset = start
    while offset < limit:
        max_count = min(CHUNK, limit - offset)
        piece = point.read(max_count)
        require(piece is not None, f'{key}: no piece at byte {offset}')
        count = len(piece.data)
        require((piece.key, piece.offset) == (key, offset),
                f'{key}@{offset}: observed {piece.key}@{piece.offset}')
        require(0 < count <= max_count and count % 2 == 0, f'{key}@{offset}: piece size {count}')
        want = raw[offset:offset + count]
        require(piece.data == want,
                f'{key}@{offset}: original-byte mismatch observed_sha256={sha256(piece.data).hexdigest()} expected_sha256={sha256(want).hexdigest()}')
        require(piece.peak_to_peak == expected_peak,
                f'{key}@{offset}: observed peak-to-peak {piece.peak_to_peak}, expected {expected_peak}')
        require(piece.last == (offset + count == len(raw)), f'{key}@{offset}: wrong last flag')
        observed.update(piece.data)
        offset += count
    print(f'{label}: {key} bytes={start}:{offset} sha256={observed.hexdigest()} peak_to_peak={piece.peak_to_peak}',
          flush=True)


def head(store, label, rows):
    with store.snapshot() as point:
        for key, raw in rows:
            consume(point, label, key, raw)
        require(point.read() is None, 'unexpected additional recording')


def serial(root):
    original = pack('<hhhh', -9, 1, 8, 3)
    with Store(root) as store:
        sequence = put(store, 'A', original)
        store.flush()
    with Store(root) as store:
        head(store, 'legacy', (('A', original),))
        for first, removed in ((-1, 1), (3, 2), (0, 4)):
            try:
                store.splice('A', first, removed, (), 0)
            except ValueError:
                continue
            raise BusinessFailure(f'invalid splice accepted at {first} deleting {removed} samples')
        head(store, 'after rejected edits', (('A', original),))
        receipt = edit(store, 1, 1, pack('<hh', 6, -2))
        require(receipt == sequence + 1, f'rejected splice changed confirmation sequence: {receipt}')
        store.flush()
    with Store(root) as store:
        head(store, 'serial cold read', (('A', pack('<hhhhh', -9, 6, -2, 8, 3)),))


def drive(store, waves, observations, before_release=None):
    ready, release = Event(), Event()

    def pause():
        ready.set()
        release.wait()

    original_id = put(store, 'A', waves.original)
    store.flush()
    with ThreadPoolExecutor(max_workers=2) as pool, store.snapshot() as original_point:
        consume(original_point, 'original before pause', 'A', waves.original, stop=CHUNK)
        first = edit(store, P_FIRST, P_REMOVED, waves.p_insert)
        require(first > original_id, f'first edit receipt did not advance: {first}')
        store.flush()
        with store.snapshot() as first_point:
            consume(first_point, 'first edit before pause', 'A', waves.p_view, stop=CHUNK)
            job = pool.submit(store.compact, pause)
            try:
                if not ready.wait(WAIT):
                    if job.done():
                        job.result()
                    raise RuntimeError('compaction did not reach the pause checkpoint')

                def foreground():
                    second = edit(store, Q_FIRST, Q_REMOVED, waves.q_insert)
                    supplement = put(store, 'B', waves.other)
                    require(first < second < supplement, f'unexpected receipts {first}, {second}, {supplement}')
                    print(f'paused receipts: P={first} Q={second} B={supplement}', flush=True)
                    observations.check('paused new point', lambda: head(store, 'paused new point', waves.latest))

                writer = pool.submit(foreground)
                try:
                    writer.result(timeout=WAIT)
                except TimeoutError as error:
                    raise BusinessFailure('foreground did not finish while compaction was parked') from error
                if before_release is not None:
                    before_release()
            finally:
                release.set()
            job.result(timeout=WAIT)
            observations.check('original continuation', lambda: consume(
                original_point, 'original continuation', 'A', waves.original, start=CHUNK))
            observations.check('first edit continuation', lambda: consume(
                first_point, 'first edit continuation', 'A', waves.p_view, start=CHUNK))
            observations.check('published new point', lambda: head(store, 'published new point', waves.latest))


def live(root):
    waves = workload()
    observations = Observations()
    with Store(root, capacity=CAPACITY) as store:
        drive(store, waves, observations)
        store.flush()
        observations.check('closing compaction', store.compact)
        current, peak = store.payload_usage()
        print(f'live payload: current={current} peak={peak}', flush=True)
        observations.check('peak payload', lambda: require(peak <= CAPACITY, f'{peak} exceeds 28 MiB'))
        observations.check('closing payload', lambda: require(current <= 20 * MIB, f'{current} exceeds 20 MiB'))
        observations.check('closing read', lambda: head(store, 'closing read', waves.latest))
    observations.finish()


def worker(root, mode):
    hold = Event()
    catalog = root / 'catalog.log'
    positions = []

    def checkpoint(start, written, full):
        print(f'CHECKPOINT {mode} {start} {written} {full}', flush=True)
        hold.wait()

    def published():
        start = positions[-1]
        length = catalog.stat().st_size - start
        checkpoint(start, length, length)

    with Store(root, capacity=CAPACITY,
               compact_short_write=checkpoint if mode == 'short' else None,
               compact_published=published if mode == 'published' else None) as store:
        drive(store, workload(), Observations(), lambda: positions.append(catalog.stat().st_size))
    raise RuntimeError('worker returned before interruption')


def interrupt(root, mode):
    argv = [sys.executable, '-B', str(Path(__file__).resolve()), '--worker', mode, str(root)]
    with subprocess.Popen(argv, stdout=subprocess.PIPE, bufsize=0) as child:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout, selectors.EVENT_READ)
                while True:
                    if not selector.select(WAIT):
                        raise RuntimeError(f'no publication checkpoint for {mode}')
                    line = child.stdout.readline().decode().strip()
                    if not line:
                        raise RuntimeError(f'worker closed output before {mode} checkpoint')
                    if line.startswith('CHECKPOINT '):
                        break
                    print(f'{mode} worker: {line}', flush=True)
            _, observed_mode, *counts = line.split()
            start, written, full = map(int, counts)
            catalog = root / 'catalog.log'
            with catalog.open('rb') as source:
                _, valid_end = scan(source)
            if catalog.stat().st_size != start + written or mode != observed_mode:
                raise RuntimeError(f'checkpoint disagrees with observed catalog length: {line}')
            if mode == 'short' and not (0 < written < full and valid_end == start):
                raise RuntimeError('checkpoint does not leave a short publication record')
            if mode == 'published' and not (0 < written == full and valid_end == start + written):
                raise RuntimeError('checkpoint does not leave a complete publication record')
            child.kill()
            status = child.wait(timeout=WAIT)
            if status != -signal.SIGKILL:
                raise RuntimeError(f'worker exited with {status}, expected SIGKILL')
        finally:
            if child.poll() is None:
                child.kill()
    print(f'{mode}: catalog_start={start} prefix={written}/{full} child_status={status}', flush=True)


def crash(root, mode):
    waves = workload()
    interrupt(root, mode)
    observations = Observations()
    extra = pack('<hh', -1, 3)
    with Store(root, capacity=CAPACITY) as store:
        observations.check('same-directory reopen', lambda: head(store, 'same-directory reopen', waves.latest))
        receipt = put(store, 'Z', extra)
        store.flush()
        observations.check('compaction after reopen', store.compact)
        print(f'{mode}: resumed put returned {receipt}', flush=True)
    with Store(root, capacity=CAPACITY) as store:
        observations.check('subsequent reopen', lambda: head(store, 'subsequent reopen', (*waves.latest, ('Z', extra))))
    observations.finish()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--case', choices=('all', 'serial', 'live', 'short', 'published'), default='all')
    parser.add_argument('--worker', nargs=2, metavar=('MODE', 'DIRECTORY'))
    args = parser.parse_args()
    if args.worker:
        mode, directory = args.worker
        worker(Path(directory), mode)
        return 2
    cases = ('serial', 'live', 'short', 'published') if args.case == 'all' else (args.case,)
    mismatches, failures = [], []
    for case in cases:
        try:
            with TemporaryDirectory(prefix=f'rackwave-splice-{case}-') as directory:
                root = Path(directory)
                if case == 'serial':
                    serial(root)
                elif case == 'live':
                    live(root)
                else:
                    crash(root, case)
        except BUSINESS_ERRORS as error:
            mismatches.append(f'{case}: {error}')
        except Exception as error:
            failures.append(f'{case}: {type(error).__name__}: {error}')
    if failures:
        print('FIXTURE_ERROR ' + ' | '.join(failures + mismatches), file=sys.stderr)
        return 2
    if mismatches:
        print(MARKER + ' ' + ' | '.join(mismatches), flush=True)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())

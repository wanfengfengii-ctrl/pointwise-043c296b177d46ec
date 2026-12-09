from pathlib import Path
from struct import pack
from tempfile import TemporaryDirectory
import unittest

from incident import crash
from rackwave import Store, VolumeFull
from rackwave.framing import frame


def put(store, key, *samples):
    data = pack('<' + 'h' * len(samples), *samples)
    return store.put(key, (data,), len(data)), data


def collect(point):
    items = []
    while True:
        piece = point.read()
        if piece is None:
            return items
        items.append((piece.key, piece.data, piece.peak_to_peak))


class StoreCase(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory(prefix='rackwave-test-')
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)


class OrdinaryTests(StoreCase):
    def test_empty_range_and_key_order(self):
        with Store(self.root) as store:
            _, right = put(store, 'Z', -4, 1)
            _, left = put(store, 'A', -32768, 32767)
            with store.snapshot() as point:
                self.assertEqual(collect(point), [('A', left, 65535), ('Z', right, 5)])
            with store.snapshot('B', 'Z') as point:
                self.assertIsNone(point.read())

    def test_unflushed_overwrite_and_reopen(self):
        with Store(self.root) as store:
            self.assertEqual(put(store, 'A', 2)[0], 1)
            store.flush()
            with store.snapshot() as old:
                sequence, new = put(store, 'A', -4, 9)
                self.assertEqual(sequence, 2)
                self.assertEqual(collect(old), [('A', b'\x02\x00', 0)])
        with Store(self.root) as store:
            with store.snapshot() as point:
                self.assertEqual(collect(point), [('A', new, 13)])
            self.assertEqual(put(store, 'B', 7)[0], 3)

    def test_ordinary_compaction_and_reopen(self):
        with Store(self.root) as store:
            put(store, 'A', -1)
            store.flush()
            _, updated = put(store, 'A', -2, 4)
            _, other = put(store, 'B', 8)
            store.flush()
            self.assertIsNotNone(store.compact())
        with Store(self.root) as store, store.snapshot() as point:
            self.assertEqual(collect(point), [('A', updated, 6), ('B', other, 0)])

    def test_length_error_and_capacity_have_no_receipt(self):
        with Store(self.root, capacity=8) as store:
            _, original = put(store, 'A', 1, 5)
            with self.assertRaises(ValueError):
                store.put('B', (b'\x01\x00',), 4)
            with self.assertRaises(VolumeFull):
                put(store, 'C', 1, 2, 3)
            self.assertEqual(put(store, 'D', 6)[0], 2)
            with store.snapshot('A', 'B') as point:
                self.assertEqual(collect(point), [('A', original, 4)])

    def test_partial_wal_frame_is_ignored(self):
        with Store(self.root) as store:
            _, original = put(store, 'A', 1, 2)
        log = self.root / 'wal.log'
        old_size = log.stat().st_size
        with log.open('ab') as file:
            file.write(frame(['A', 2, 'absent.pack', 0, 4, 8])[:14])
        with Store(self.root) as store, store.snapshot() as point:
            self.assertEqual(collect(point), [('A', original, 1)])
            self.assertEqual(log.stat().st_size, old_size)
            self.assertEqual(put(store, 'B', 9)[0], 2)


class ReplacementTests(StoreCase):
    def test_partly_read_snapshot_after_compaction(self):
        with Store(self.root) as store:
            _, original = put(store, 'A', 2, 3, 7)
            store.flush()
            with store.snapshot() as point:
                first = point.read(2)
                self.assertEqual(first.data, original[:2])
                self.assertEqual(first.peak_to_peak, 5)
                put(store, 'A', -6, 5, 4)
                store.compact()
                remaining = point.read()
                self.assertEqual((remaining.offset, remaining.data, remaining.last), (2, original[2:], True))
                self.assertIsNone(point.read())

    def test_short_catalog_publication_reopens(self):
        crash(self.root, size=64 << 10)


if __name__ == '__main__':
    unittest.main()

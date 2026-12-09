import sys
from array import array


class Amplitude:
    def __init__(self):
        self.low = 32767
        self.high = -32768

    def add(self, data):
        samples = array('h')
        samples.frombytes(data)
        if sys.byteorder != 'little':
            samples.byteswap()
        self.low = min(self.low, min(samples))
        self.high = max(self.high, max(samples))

    @property
    def span(self):
        return self.high - self.low

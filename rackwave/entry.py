from dataclasses import dataclass, replace


@dataclass(frozen=True)
class Source:
    pack: str
    start: int
    size: int


@dataclass(frozen=True)
class Entry:
    key: str
    sequence: int
    pack: str
    start: int
    size: int
    peak: int
    ranges: tuple = ()

    @property
    def segments(self):
        return self.ranges or (Source(self.pack, self.start, self.size),)

    def in_pack(self, pack, start):
        return replace(self, pack=pack, start=start)

    def encode(self):
        fields = [self.key, self.sequence, self.pack, self.start, self.size, self.peak]
        if self.ranges:
            fields.append([[source.pack, source.start, source.size] for source in self.ranges])
        return fields

    @classmethod
    def decode(cls, item):
        if len(item) == 6:
            return cls(*item)
        fields, ranges = item[:6], item[6]
        return cls(*fields, tuple(Source(*source) for source in ranges))

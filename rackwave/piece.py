from dataclasses import dataclass


@dataclass(frozen=True)
class Piece:
    """One returned slice of a block, at an offset relative to that block."""

    key: str
    offset: int
    data: bytes
    peak_to_peak: int
    last: bool

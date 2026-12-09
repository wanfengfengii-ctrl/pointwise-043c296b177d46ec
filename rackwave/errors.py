class VolumeFull(OSError):
    """The requested payload cannot fit on the recording volume."""


class PayloadUnavailable(OSError):
    """A named recording cannot supply its recorded bytes."""


class BadRecord(ValueError):
    """A complete persisted record does not satisfy the file format."""

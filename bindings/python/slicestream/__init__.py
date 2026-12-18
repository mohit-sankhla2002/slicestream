"""Python bindings and zero-dependency HTTP/DICOMweb client for slicestream."""

from .client import SlicestreamClient
from .embedded import Frame, Series, SlicestreamError, version

__all__ = [
    "SlicestreamError",
    "Frame",
    "Series",
    "SlicestreamClient",
    "version",
]

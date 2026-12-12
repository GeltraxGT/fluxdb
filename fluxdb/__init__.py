"""FluxDB — log-structured storage with flux compaction + learned index."""

__version__ = "0.1.0"

try:
    from .engine import FluxDB  # noqa: F401
except ImportError:  # engine lands in Slice A
    FluxDB = None  # type: ignore

__all__ = ["FluxDB", "__version__"]

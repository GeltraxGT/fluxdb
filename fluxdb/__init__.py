"""FluxDB — log-structured storage with flux compaction + learned index."""

from .engine import FluxDB

__version__ = "0.1.0"

__all__ = ["FluxDB", "__version__"]

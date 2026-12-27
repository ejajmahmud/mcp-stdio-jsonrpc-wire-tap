"""MCP Stdio JSON-RPC Wire Tap for NDJSON stream auditing and latency profiling."""
from .core import (
    PairedCall,
    ProtocolViolation,
    WireTapError,
    WireTapReport,
    inspect_wire_stream,
    percentile,
)

__version__ = "0.1.0"
__all__ = [
    "PairedCall",
    "ProtocolViolation",
    "WireTapError",
    "WireTapReport",
    "inspect_wire_stream",
    "percentile",
]

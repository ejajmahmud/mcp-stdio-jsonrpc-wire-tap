"""JSON-RPC 2.0 NDJSON stream parser, ID correlator, protocol checker, and p95 profiler."""
import json
import math
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

JsonId = Union[str, int]


class WireTapError(ValueError):
    """Raised when wire stream input type is invalid."""


@dataclass(frozen=True)
class ProtocolViolation:
    """Protocol or wire-level anomaly detected in the stream."""

    line_no: int
    code: str
    message: str
    rpc_id: Optional[JsonId] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "line_no": self.line_no,
            "code": self.code,
            "message": self.message,
            "rpc_id": self.rpc_id,
        }


@dataclass(frozen=True)
class PairedCall:
    """Matched JSON-RPC request and response."""

    rpc_id: JsonId
    method: str
    tool_name: Optional[str]
    request_line: int
    response_line: int
    latency_ms: Optional[float]
    is_error: bool
    error_code: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "rpc_id": self.rpc_id,
            "method": self.method,
            "tool_name": self.tool_name,
            "request_line": self.request_line,
            "response_line": self.response_line,
            "latency_ms": None if self.latency_ms is None else round(self.latency_ms, 3),
            "is_error": self.is_error,
            "error_code": self.error_code,
        }


@dataclass(frozen=True)
class WireTapReport:
    """Aggregate MCP wire-tap diagnostics and latency breakdown."""

    healthy: bool
    total_frames: int
    request_count: int
    notification_count: int
    response_count: int
    paired_calls: List[PairedCall]
    orphaned_requests: List[Dict[str, Any]]
    violations: List[ProtocolViolation]
    p50_latency_ms: Optional[float]
    p95_latency_ms: Optional[float]
    tool_stats: Dict[str, Dict[str, Any]]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "healthy": self.healthy,
            "total_frames": self.total_frames,
            "request_count": self.request_count,
            "notification_count": self.notification_count,
            "response_count": self.response_count,
            "paired_calls": [c.to_dict() for c in self.paired_calls],
            "orphaned_requests": self.orphaned_requests,
            "violations": [v.to_dict() for v in self.violations],
            "p50_latency_ms": None if self.p50_latency_ms is None else round(self.p50_latency_ms, 3),
            "p95_latency_ms": None if self.p95_latency_ms is None else round(self.p95_latency_ms, 3),
            "tool_stats": self.tool_stats,
        }


def percentile(values: Sequence[float], pct: float) -> Optional[float]:
    """Compute linear-interpolated percentile in [0, 100] over sorted numeric values."""
    if not values:
        return None
    if not (0.0 <= pct <= 100.0):
        raise WireTapError("Percentile must be between 0 and 100.")
    ordered = sorted(float(v) for v in values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return ordered[lo]
    frac = rank - lo
    return ordered[lo] + frac * (ordered[hi] - ordered[lo])


def _extract_envelope(raw_obj: Dict[str, Any]) -> Tuple[Optional[float], Dict[str, Any]]:
    """Support either direct JSON-RPC frames (with optional ts_ms) or {'ts_ms': ..., 'payload': {...}}."""
    ts: Optional[float] = None
    if "ts_ms" in raw_obj and raw_obj["ts_ms"] is not None:
        ts = float(raw_obj["ts_ms"])
    elif "timestamp_ms" in raw_obj and raw_obj["timestamp_ms"] is not None:
        ts = float(raw_obj["timestamp_ms"])
    payload = raw_obj.get("payload")
    if isinstance(payload, dict) and "jsonrpc" in payload:
        return ts, payload
    return ts, raw_obj


def _is_valid_id(val: Any) -> bool:
    return isinstance(val, (str, int)) and not isinstance(val, bool)


def inspect_wire_stream(ndjson_text: str) -> WireTapReport:
    """Parse an NDJSON MCP stdio stream, validate JSON-RPC 2.0, pair IDs, and compute latency stats."""
    if not isinstance(ndjson_text, str):
        raise WireTapError("ndjson_text must be a string.")
    lines = [ln for ln in ndjson_text.splitlines() if ln.strip()]
    if not lines:
        raise WireTapError("Wire stream is empty.")

    violations: List[ProtocolViolation] = []
    in_flight: Dict[JsonId, Dict[str, Any]] = {}
    paired: List[PairedCall] = []
    req_count = 0
    notif_count = 0
    resp_count = 0

    for line_no, raw_line in enumerate(lines, start=1):
        try:
            obj = json.loads(raw_line)
        except json.JSONDecodeError as exc:
            violations.append(ProtocolViolation(line_no, "MALFORMED_JSON", f"Invalid JSON: {exc.msg}"))
            continue

        if not isinstance(obj, dict):
            violations.append(ProtocolViolation(line_no, "NON_OBJECT_FRAME", "JSON-RPC frame must be a JSON object."))
            continue

        try:
            ts_ms, frame = _extract_envelope(obj)
        except (TypeError, ValueError):
            violations.append(ProtocolViolation(line_no, "INVALID_TIMESTAMP", "Non-numeric ts_ms value."))
            continue

        if frame.get("jsonrpc") != "2.0":
            violations.append(
                ProtocolViolation(line_no, "INVALID_JSONRPC_VERSION", f"Expected jsonrpc='2.0', got {frame.get('jsonrpc')!r}.")
            )

        has_method = "method" in frame
        has_result = "result" in frame
        has_error = "error" in frame
        has_id = "id" in frame
        rpc_id = frame.get("id")

        if has_method:
            if not isinstance(frame["method"], str) or not frame["method"]:
                violations.append(ProtocolViolation(line_no, "INVALID_METHOD", "Request/notification method must be a non-empty string."))
                continue
            if not has_id or rpc_id is None:
                notif_count += 1
                continue
            if not _is_valid_id(rpc_id):
                violations.append(ProtocolViolation(line_no, "INVALID_ID_TYPE", f"Invalid request id type: {type(rpc_id).__name__}"))
                continue
            req_count += 1
            if rpc_id in in_flight:
                violations.append(
                    ProtocolViolation(line_no, "DUPLICATE_INFLIGHT_ID", f"Request id {rpc_id!r} reused while still in flight.", rpc_id=rpc_id)
                )
            tool_name: Optional[str] = None
            if frame["method"] == "tools/call" and isinstance(frame.get("params"), dict):
                raw_tool = frame["params"].get("name")
                if isinstance(raw_tool, str):
                    tool_name = raw_tool
            in_flight[rpc_id] = {
                "line_no": line_no,
                "method": frame["method"],
                "tool_name": tool_name,
                "ts_ms": ts_ms,
            }
        elif has_result or has_error:
            resp_count += 1
            if has_result and has_error:
                violations.append(ProtocolViolation(line_no, "AMBIGUOUS_RESPONSE", "Response contains both 'result' and 'error'.", rpc_id=rpc_id if _is_valid_id(rpc_id) else None))
            if not has_id or not _is_valid_id(rpc_id):
                violations.append(ProtocolViolation(line_no, "RESPONSE_MISSING_ID", "Response must carry a valid string/int id."))
                continue
            err_code: Optional[int] = None
            if has_error:
                err_obj = frame.get("error")
                if not isinstance(err_obj, dict) or not isinstance(err_obj.get("code"), int) or not isinstance(err_obj.get("message"), str):
                    violations.append(ProtocolViolation(line_no, "INVALID_ERROR_OBJECT", "JSON-RPC error must define int 'code' and str 'message'.", rpc_id=rpc_id))
                else:
                    err_code = err_obj["code"]

            pending = in_flight.pop(rpc_id, None)
            if pending is None:
                violations.append(ProtocolViolation(line_no, "UNSOLICITED_RESPONSE", f"Response id {rpc_id!r} has no matching in-flight request.", rpc_id=rpc_id))
                continue

            latency: Optional[float] = None
            if ts_ms is not None and pending["ts_ms"] is not None:
                latency = ts_ms - pending["ts_ms"]
                if latency < 0:
                    violations.append(ProtocolViolation(line_no, "NEGATIVE_LATENCY", f"Response timestamp precedes request for id {rpc_id!r}.", rpc_id=rpc_id))

            paired.append(
                PairedCall(
                    rpc_id=rpc_id,
                    method=pending["method"],
                    tool_name=pending["tool_name"],
                    request_line=pending["line_no"],
                    response_line=line_no,
                    latency_ms=latency,
                    is_error=has_error,
                    error_code=err_code,
                )
            )
        else:
            violations.append(ProtocolViolation(line_no, "UNKNOWN_FRAME_KIND", "Frame is neither request, notification, nor response."))

    orphans: List[Dict[str, Any]] = []
    for rpc_id, pending in in_flight.items():
        orphans.append({"rpc_id": rpc_id, "method": pending["method"], "tool_name": pending["tool_name"], "request_line": pending["line_no"]})
        violations.append(ProtocolViolation(pending["line_no"], "ORPHANED_REQUEST", f"Request id {rpc_id!r} ({pending['method']}) never received a response.", rpc_id=rpc_id))

    all_latencies = [c.latency_ms for c in paired if c.latency_ms is not None and c.latency_ms >= 0]
    by_label: Dict[str, List[PairedCall]] = defaultdict(list)
    for call in paired:
        label = call.tool_name if call.tool_name else call.method
        by_label[label].append(call)

    tool_stats: Dict[str, Dict[str, Any]] = {}
    for label, calls in sorted(by_label.items()):
        lats = [c.latency_ms for c in calls if c.latency_ms is not None and c.latency_ms >= 0]
        errs = sum(1 for c in calls if c.is_error)
        tool_stats[label] = {
            "count": len(calls),
            "errors": errs,
            "error_rate": round(errs / len(calls), 4),
            "p50_ms": None if not lats else round(percentile(lats, 50.0) or 0.0, 3),
            "p95_ms": None if not lats else round(percentile(lats, 95.0) or 0.0, 3),
            "max_ms": None if not lats else round(max(lats), 3),
        }

    return WireTapReport(
        healthy=len(violations) == 0,
        total_frames=len(lines),
        request_count=req_count,
        notification_count=notif_count,
        response_count=resp_count,
        paired_calls=paired,
        orphaned_requests=orphans,
        violations=violations,
        p50_latency_ms=percentile(all_latencies, 50.0),
        p95_latency_ms=percentile(all_latencies, 95.0),
        tool_stats=tool_stats,
    )

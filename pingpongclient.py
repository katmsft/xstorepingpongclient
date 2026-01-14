#!/usr/bin/env python3
"""NetLibPing CLI

This is a standalone Python client that mimics the request shape built by
`XfeTestStorageAccount.CreateNetLibPingRequestManager(...)`:

- HTTP method: GET
- Target: Blob service endpoint (account root or /{container}/{blob})
- Query: comp=netlibping
- Optional query params used by tests:
  - pingrequestsize
  - pingresponsesize
  - pingtype

Authentication:
- Intended to be used with a SAS token (passed via --sas).

Example:
  python tools/netlibping_cli.py \
    --account myaccount --container mycontainer --blob pingblob \
    --sas "?sv=...&sr=b&sp=r&se=...&sig=..." \
    --ping-type NetLibPing --ping-request-size 1024 --ping-response-size 1024 \
        --ping-count 10 --parallel 4

Dry run (print URL only):
    python tools/netlibping_cli.py \
        --account myaccount --container mycontainer --blob pingblob \
        --sas "?sv=...&sr=b&sp=r&se=...&sig=..." \
        --ping-type NetLibPing --ping-request-size 1024 --ping-response-size 1024 \
        --ping-count 10 --parallel 4 --dry-run
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime
import http.client
import json
import os
import queue
import re
import statistics
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from typing import Iterable, List, Optional, Tuple


# -----------------------------------------------------------------------------
# User-editable defaults
# -----------------------------------------------------------------------------
# If you do not pass a corresponding CLI flag, these values will be used.
# Leave required fields blank to force explicit CLI input.

DEFAULT_ACCOUNT = "qp9xscnch1pe20gx"  # e.g. "myaccount"
DEFAULT_CONTAINER = "pingpong"  # e.g. "mycontainer"
DEFAULT_BLOB = "?"  # e.g. "myblob" (can include '/')

# SAS token query string, with or without leading '?'.
# Example: "?sv=...&sr=b&sp=r&se=...&sig=...".
DEFAULT_SAS = ""

# If set, overrides the computed host entirely (still appends /container/blob).
# Example: "https://myaccount.blob.preprod.core.windows.net"
DEFAULT_BASE_URL = ""

DEFAULT_SCHEME = "https"
DEFAULT_ENDPOINT_SUFFIX = "blob.preprod.core.windows.net"

DEFAULT_PING_TYPE = "BNetLibPing"
# Leave these as None to omit query params (server defaults apply).
DEFAULT_PING_REQUEST_SIZE: Optional[int] = 1024
DEFAULT_PING_RESPONSE_SIZE: Optional[int] = 1024

DEFAULT_PING_COUNT = 10
DEFAULT_MAX_TOTAL_PING_COUNT = 10000
DEFAULT_PARALLEL = 100
DEFAULT_TIMEOUT_S = 30.0
DEFAULT_PRINT_BODY = True
DEFAULT_LOG_DIR = "."
DEFAULT_REUSE_CONNECTION = False

# Default REST API version header. You can override with --x-ms-version.
# For NetLibPing tests, we commonly validate against tagged versions like V2025_01_05.
DEFAULT_X_MS_VERSION = "2025-01-05"

DEFAULT_USER_AGENT = "netlibping-cli/1.0"


@dataclass(frozen=True)
class PingResult:
    ok: bool
    status: Optional[int]
    elapsed_s: float
    body_len: int
    request_id: Optional[str] = None
    client_request_id: Optional[str] = None
    row_command_e2e_time_us: Optional[float] = None
    round_trip_network_command_only_time: Optional[float] = None
    error: Optional[str] = None
    response_body: Optional[str] = None


_PRINT_LOCK = threading.Lock()


def _logger_main(log_queue: "queue.Queue[Optional[str]]") -> None:
    # Single consumer that prints complete log blocks, ensuring request logs don't interleave.
    while True:
        item = log_queue.get()
        try:
            if item is None:
                return
            with _PRINT_LOCK:
                sys.stdout.write(item)
                if not item.endswith("\n"):
                    sys.stdout.write("\n")
                sys.stdout.flush()
        finally:
            log_queue.task_done()


class _TeeTextIO:
    def __init__(self, primary, secondary):
        self._primary = primary
        self._secondary = secondary
        self._lock = threading.Lock()

    def write(self, s: str) -> int:
        with self._lock:
            n = self._primary.write(s)
            self._primary.flush()
            self._secondary.write(s)
            self._secondary.flush()
            return n

    def flush(self) -> None:
        with self._lock:
            self._primary.flush()
            self._secondary.flush()

    def isatty(self) -> bool:
        try:
            return bool(self._primary.isatty())
        except Exception:
            return False


def _redact_base_url_for_log(base_url: str) -> str:
    # base_url may include a query string; redact potential secrets.
    try:
        return _redact_url(base_url, show_sas=False)
    except Exception:
        return base_url


def _print_run_header(*, args: argparse.Namespace, url: str, total_planned: int) -> None:
    print("RunHeader:")
    print(f"  start_local: {datetime.datetime.now().isoformat(timespec='seconds')}")
    print(f"  account: {args.account}")
    print(f"  container: {args.container}")
    print(f"  blob: {args.blob}")
    if hasattr(args, "blob_original"):
        print(f"  blob_original: {getattr(args, 'blob_original')}")
    if hasattr(args, "blob_randomized"):
        print(f"  blob_randomized: {bool(getattr(args, 'blob_randomized'))}")
    if hasattr(args, "blob_randomized_per_request"):
        print(f"  blob_randomized_per_request: {bool(getattr(args, 'blob_randomized_per_request'))}")
    print(f"  base_url: {_redact_base_url_for_log(args.base_url) if args.base_url else ''}")
    print(f"  scheme: {args.scheme}")
    print(f"  endpoint_suffix: {args.endpoint_suffix}")
    print(f"  sas_provided: {bool(args.sas)}")
    print(f"  ping_type: {args.ping_type}")
    print(f"  ping_request_size: {args.ping_request_size}")
    print(f"  ping_response_size: {args.ping_response_size}")
    print(f"  parallel: {args.parallel}")
    print(f"  ping_count_per_worker: {args.ping_count}")
    print(f"  total_planned: {total_planned}")
    print(f"  timeout_s: {args.timeout}")
    if hasattr(args, "reuse_connection"):
        print(f"  reuse_connection: {bool(getattr(args, 'reuse_connection'))}")
    print(f"  x_ms_version: {args.x_ms_version}")
    print(f"  print_body: {args.print_body}")
    print(f"  max_total_ping_count: {args.max_total_ping_count}")
    # Always redact SAS in logs regardless of --show-sas.
    print(f"  url: {_redact_url(url, show_sas=False)}")
    print("EndRunHeader")


def _coerce_float(value: object) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        m = re.search(r"[-+]?\d+(?:\.\d+)?", value)
        if not m:
            return None
        try:
            return float(m.group(0))
        except Exception:
            return None
    return None


def _find_first_field_value(obj: object, *, names_lower: set[str]) -> Optional[float]:
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(k, str) and k.strip().lower() in names_lower:
                coerced = _coerce_float(v)
                if coerced is not None:
                    return coerced
            coerced = _find_first_field_value(v, names_lower=names_lower)
            if coerced is not None:
                return coerced
    elif isinstance(obj, list):
        for item in obj:
            coerced = _find_first_field_value(item, names_lower=names_lower)
            if coerced is not None:
                return coerced
    return None


def _extract_metrics_from_text(text: str) -> Tuple[Optional[float], Optional[float]]:
    row_us: Optional[float] = None
    rtt_cmd_only: Optional[float] = None

    # Prefer JSON parsing when possible.
    try:
        parsed = json.loads(text)
    except Exception:
        parsed = None

    if parsed is not None:
        row_us = _find_first_field_value(
            parsed,
            names_lower={"rowcommande2etimeinus", "rowcommande2etimeinμs", "rowcommande2etimeinmus"},
        )
        rtt_cmd_only = _find_first_field_value(
            parsed,
            names_lower={
                "roundtripnetworkcommandonlytime",
                "roundtripnetworkcommandonlytimeinus",
                "roundtripnetworkcommandonlytimeus",
            },
        )

    # Fallback: regex search for key/value pairs in non-JSON responses.
    if row_us is None:
        m = re.search(r"(?:^|[^\w])RowCommandE2ETimeInUs\s*[:=]\s*([-+]?\d+(?:\.\d+)?)", text)
        if m:
            row_us = _coerce_float(m.group(1))

    if rtt_cmd_only is None:
        m = re.search(
            r"(?:^|[^\w])RoundTripNetworkCommandOnlyTime(?:InUs|Us)?\s*[:=]\s*([-+]?\d+(?:\.\d+)?)",
            text,
        )
        if m:
            rtt_cmd_only = _coerce_float(m.group(1))

    return row_us, rtt_cmd_only


def _rfc1123_utc_now() -> str:
    # Example: 'Tue, 15 Nov 1994 08:12:31 GMT'
    import datetime

    return datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")


def _strip_leading_qmark(s: str) -> str:
    s = s.strip()
    if s.startswith("?"):
        return s[1:]
    return s


def _redact_url(url: str, *, show_sas: bool) -> str:
    if show_sas:
        return url

    parsed = urllib.parse.urlsplit(url)
    if not parsed.query:
        return url

    redacted_keys = {
        # Standard SAS signature field
        "sig",
        "signature",
        # Be conservative: sometimes tokens are named this way
        "token",
        "access_token",
    }

    parts: List[Tuple[str, str]] = []
    for k, v in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True):
        if k.lower() in redacted_keys:
            parts.append((k, "<redacted>"))
        else:
            parts.append((k, v))

    new_query = urllib.parse.urlencode(parts, doseq=True)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, new_query, parsed.fragment))


def build_netlibping_url(
    *,
    account: str,
    container: str,
    blob: str,
    base_url: Optional[str],
    scheme: str,
    endpoint_suffix: str,
    sas: Optional[str],
    ping_type: Optional[str],
    ping_request_size: Optional[int],
    ping_response_size: Optional[int],
) -> str:
    if base_url:
        parsed_base = urllib.parse.urlparse(base_url)
        if not parsed_base.scheme:
            raise ValueError(f"--base-url must include scheme (got: {base_url!r})")
        if not parsed_base.netloc:
            raise ValueError(f"--base-url must include host (got: {base_url!r})")

        base_scheme = parsed_base.scheme
        base_netloc = parsed_base.netloc
        base_path = parsed_base.path or ""
        base_query = parsed_base.query or ""
    else:
        base_scheme = scheme
        base_netloc = f"{account}.{endpoint_suffix.lstrip('.')}"
        base_path = ""
        base_query = ""

    path = base_path.rstrip("/")

    # Container names should not contain '/'
    path += "/" + urllib.parse.quote(container, safe="")
    # Blob names can contain '/', so preserve it (C# code appends as-is).
    path += "/" + urllib.parse.quote(blob, safe="/@:+~$-_.!*'(),")

    # Build our query parameters first.
    params: List[Tuple[str, str]] = []

    # Preserve any query from --base-url.
    if base_query:
        params.extend(urllib.parse.parse_qsl(base_query, keep_blank_values=True))

    # Match the C# code: always comp=netlibping
    params.append(("comp", "netlibping"))

    if ping_request_size is not None:
        params.append(("pingrequestsize", str(ping_request_size)))
    if ping_response_size is not None:
        params.append(("pingresponsesize", str(ping_response_size)))
    if ping_type is not None:
        params.append(("pingtype", ping_type))

    encoded = urllib.parse.urlencode(params, doseq=True)

    # Append SAS without parsing/re-encoding to avoid signature corruption.
    sas_qs = _strip_leading_qmark(sas) if sas else ""
    sas_qs = sas_qs.lstrip("&").rstrip("&")

    if sas_qs:
        if encoded:
            query = f"{encoded}&{sas_qs}"
        else:
            query = sas_qs
    else:
        query = encoded

    query = query.rstrip("&")

    return urllib.parse.urlunparse((base_scheme, base_netloc, path or "/", "", query, ""))


def _http_get(
    url: str,
    *,
    x_ms_version: str,
    timeout_s: float,
    user_agent: str,
    client_request_id: str,
    reuse_connection: bool,
) -> Tuple[int, bytes, Optional[str]]:
    request = urllib.request.Request(url, method="GET")
    # Even with SAS, many stacks expect these headers.
    request.add_header("x-ms-version", x_ms_version)
    request.add_header("x-ms-date", _rfc1123_utc_now())
    request.add_header("User-Agent", user_agent)
    request.add_header("x-ms-client-request-id", client_request_id)
    request.add_header("Connection", "keep-alive" if reuse_connection else "close")

    with urllib.request.urlopen(request, timeout=timeout_s) as response:
        status = int(getattr(response, "status", response.getcode()))
        body = response.read() or b""
        request_id = None
        try:
            request_id = response.headers.get("x-ms-request-id")
        except Exception:
            request_id = None
        return status, body, request_id


def _split_url_for_http_client(url: str) -> Tuple[str, str, int, str]:
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in {"http", "https"}:
        raise ValueError(f"Unsupported scheme for connection reuse: {parsed.scheme!r}")
    host = parsed.hostname
    if not host:
        raise ValueError(f"URL missing hostname: {url!r}")
    port = parsed.port
    if port is None:
        port = 443 if parsed.scheme == "https" else 80
    target = parsed.path or "/"
    if parsed.query:
        target += "?" + parsed.query
    return parsed.scheme, host, port, target


def _create_reusable_connection(url: str, *, timeout_s: float) -> http.client.HTTPConnection:
    scheme, host, port, _ = _split_url_for_http_client(url)
    if scheme == "https":
        return http.client.HTTPSConnection(host, port=port, timeout=timeout_s)
    return http.client.HTTPConnection(host, port=port, timeout=timeout_s)


def _http_get_reuse(
    conn: http.client.HTTPConnection,
    url: str,
    *,
    x_ms_version: str,
    timeout_s: float,
    user_agent: str,
    client_request_id: str,
    reuse_connection: bool,
) -> Tuple[int, bytes, Optional[str]]:
    scheme, host, port, target = _split_url_for_http_client(url)
    desired_port = port
    conn_port = getattr(conn, "port", None)
    conn_host = getattr(conn, "host", None)
    if conn_host != host or (conn_port is not None and int(conn_port) != int(desired_port)):
        raise ValueError(
            f"Reusable connection host mismatch: conn={conn_host}:{conn_port} url={host}:{desired_port}"
        )

    # http.client uses its own timeout handling; keep it in sync.
    try:
        conn.timeout = timeout_s
    except Exception:
        pass

    headers = {
        "x-ms-version": x_ms_version,
        "x-ms-date": _rfc1123_utc_now(),
        "User-Agent": user_agent,
        "x-ms-client-request-id": client_request_id,
        "Connection": "keep-alive" if reuse_connection else "close",
    }

    conn.request("GET", target, headers=headers)
    resp = conn.getresponse()
    status = int(getattr(resp, "status", 0) or 0)
    body = resp.read() or b""
    request_id: Optional[str]
    try:
        request_id = resp.getheader("x-ms-request-id")
    except Exception:
        request_id = None
    return status, body, request_id


def _run_one(
    url: str,
    *,
    x_ms_version: str,
    timeout_s: float,
    user_agent: str,
    print_body: bool,
    log_queue: Optional["queue.Queue[Optional[str]]"] = None,
    reuse_connection: bool = False,
    http_connection: Optional[http.client.HTTPConnection] = None,
    worker_index: Optional[int] = None,
    worker_request_index: Optional[int] = None,
    worker_total_requests: Optional[int] = None,
) -> PingResult:
    start = time.perf_counter()
    client_request_id = str(uuid.uuid4())

    worker_part = ""
    if worker_index is not None:
        worker_part = f" worker={worker_index}"
        if worker_request_index is not None and worker_total_requests is not None:
            worker_part += f" request={worker_request_index + 1}/{worker_total_requests}"

    log_lines: List[str] = []
    log_lines.append(
        f"----- BEGIN PING REQUEST{worker_part} url={_redact_url(url, show_sas=False)} x-ms-client-request-id={client_request_id} -----\n"
    )
    try:
        if http_connection is not None:
            status, body, request_id = _http_get_reuse(
                http_connection,
                url,
                x_ms_version=x_ms_version,
                timeout_s=timeout_s,
                user_agent=user_agent,
                client_request_id=client_request_id,
                reuse_connection=reuse_connection,
            )
        else:
            status, body, request_id = _http_get(
                url,
                x_ms_version=x_ms_version,
                timeout_s=timeout_s,
                user_agent=user_agent,
                client_request_id=client_request_id,
                reuse_connection=reuse_connection,
            )
        elapsed = time.perf_counter() - start

        decoded_text: Optional[str] = None
        try:
            decoded_text = body.decode("utf-8", errors="replace")
        except Exception:
            decoded_text = None

        row_us, rtt_cmd_only = (None, None)
        if decoded_text is not None:
            row_us, rtt_cmd_only = _extract_metrics_from_text(decoded_text)

        ok = 200 <= status < 300
        error_text: Optional[str] = None
        response_body_for_result: Optional[str] = None
        if not ok:
            error_text = f"HTTP {status}"
            response_body_for_result = decoded_text
            if response_body_for_result is not None and len(response_body_for_result) > 16_384:
                response_body_for_result = response_body_for_result[:16_384] + "\n...<truncated>..."

        effective_request_id = request_id or "<missing>"
        log_lines.append(
            f"----- BEGIN PING RESPONSE{worker_part} status={status} x-ms-request-id={effective_request_id} x-ms-client-request-id={client_request_id} -----\n"
        )
        if print_body:
            try:
                text = body.decode("utf-8", errors="replace")
            except Exception:
                text = repr(body[:256])
            log_lines.append(text)
            if not text.endswith("\n"):
                log_lines.append("\n")
        else:
            log_lines.append(f"(body omitted; {len(body)} bytes)\n")
        log_lines.append(f"----- END PING RESPONSE x-ms-request-id={effective_request_id} -----\n")
        if ok:
            log_lines.append(f"----- END PING REQUEST{worker_part} status={status} elapsed_s={elapsed:.6f} -----\n")
        else:
            log_lines.append(
                f"----- END PING REQUEST{worker_part} status={status} elapsed_s={elapsed:.6f} error={error_text} -----\n"
            )

        if log_queue is not None:
            log_queue.put("".join(log_lines))
        return PingResult(
            ok=ok,
            status=status,
            elapsed_s=elapsed,
            body_len=len(body),
            request_id=request_id,
            client_request_id=client_request_id,
            row_command_e2e_time_us=row_us,
            round_trip_network_command_only_time=rtt_cmd_only,
            error=error_text,
            response_body=response_body_for_result,
        )
    except urllib.error.HTTPError as e:
        elapsed = time.perf_counter() - start
        try:
            body = e.read() or b""
        except Exception:
            body = b""

        request_id = None
        try:
            request_id = e.headers.get("x-ms-request-id") if getattr(e, "headers", None) is not None else None
        except Exception:
            request_id = None

        body_text: Optional[str]
        if body:
            body_text = body.decode("utf-8", errors="replace")
        else:
            body_text = None

        # Avoid flooding logs on huge error bodies.
        if body_text is not None and len(body_text) > 16_384:
            body_text = body_text[:16_384] + "\n...<truncated>..."

        row_us, rtt_cmd_only = (None, None)
        if body_text is not None:
            row_us, rtt_cmd_only = _extract_metrics_from_text(body_text)

        effective_request_id = request_id or "<missing>"
        status = int(getattr(e, "code", 0) or 0)
        log_lines.append(
            f"----- BEGIN PING RESPONSE{worker_part} status={status} x-ms-request-id={effective_request_id} x-ms-client-request-id={client_request_id} -----\n"
        )
        if print_body and body_text is not None:
            log_lines.append(body_text)
            if not body_text.endswith("\n"):
                log_lines.append("\n")
        else:
            log_lines.append(f"(body omitted; {len(body)} bytes)\n")
        log_lines.append(f"----- END PING RESPONSE x-ms-request-id={effective_request_id} -----\n")
        log_lines.append(
            f"----- END PING REQUEST{worker_part} status={status} elapsed_s={elapsed:.6f} error={str(e)} -----\n"
        )
        if log_queue is not None:
            log_queue.put("".join(log_lines))

        return PingResult(
            ok=False,
            status=int(getattr(e, "code", 0) or 0),
            elapsed_s=elapsed,
            body_len=len(body),
            request_id=request_id,
            client_request_id=client_request_id,
            row_command_e2e_time_us=row_us,
            round_trip_network_command_only_time=rtt_cmd_only,
            error=str(e),
            response_body=body_text,
        )
    except Exception as e:  # noqa: BLE001
        elapsed = time.perf_counter() - start
        log_lines.append(
            f"----- END PING REQUEST{worker_part} status=<exception> elapsed_s={elapsed:.6f} error={str(e)} -----\n"
        )
        if log_queue is not None:
            log_queue.put("".join(log_lines))
        return PingResult(
            ok=False,
            status=None,
            elapsed_s=elapsed,
            body_len=0,
            request_id=None,
            client_request_id=client_request_id,
            row_command_e2e_time_us=None,
            round_trip_network_command_only_time=None,
            error=str(e),
        )


def _percentile(values: List[float], p: float) -> float:
    if not values:
        return float("nan")
    if p <= 0:
        return min(values)
    if p >= 100:
        return max(values)
    s = sorted(values)
    k = (len(s) - 1) * (p / 100.0)
    f = int(k)
    c = min(f + 1, len(s) - 1)
    if f == c:
        return s[f]
    d0 = s[f] * (c - k)
    d1 = s[c] * (k - f)
    return d0 + d1


def main(argv: Optional[Iterable[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Send NetLibPing (comp=netlibping) GET requests.")

    target = parser.add_argument_group("target")
    target.add_argument(
        "--account",
        default=DEFAULT_ACCOUNT,
        help="Storage account name (used when --base-url is not provided)",
    )
    target.add_argument("--container", default=DEFAULT_CONTAINER, help="Container name")
    target.add_argument("--blob", default=DEFAULT_BLOB, help="Blob name (use '?' to randomize per request)")
    target.add_argument(
        "--base-url",
        default=DEFAULT_BASE_URL,
        help="Override full base URL, e.g. 'https://account.blob.preprod.core.windows.net' or other internal XFE endpoint.",
    )
    target.add_argument(
        "--scheme",
        default=DEFAULT_SCHEME,
        choices=["http", "https"],
        help="Scheme when building URL",
    )
    target.add_argument(
        "--endpoint-suffix",
        default=DEFAULT_ENDPOINT_SUFFIX,
        help="Endpoint host suffix when building URL (default: blob.preprod.core.windows.net)",
    )

    auth = parser.add_argument_group("auth")
    auth.add_argument(
        "--sas",
        default=DEFAULT_SAS,
        help="SAS token query string (with or without leading '?'). Example: '?sv=...&sr=b&sig=...'.",
    )

    ping = parser.add_argument_group("ping")
    ping.add_argument("--ping-type", default=DEFAULT_PING_TYPE, help="pingtype query value")
    ping.add_argument("--ping-request-size", type=int, default=DEFAULT_PING_REQUEST_SIZE, help="pingrequestsize query value")
    ping.add_argument("--ping-response-size", type=int, default=DEFAULT_PING_RESPONSE_SIZE, help="pingresponsesize query value")

    run = parser.add_argument_group("run")
    run.add_argument(
        "--ping-count",
        "--count",
        dest="ping_count",
        type=int,
        default=DEFAULT_PING_COUNT,
        help="Requests each worker sends (total planned = ping_count * parallel)",
    )
    run.add_argument(
        "--max-total-ping-count",
        dest="max_total_ping_count",
        type=int,
        default=DEFAULT_MAX_TOTAL_PING_COUNT,
        help="Safety guard: refuse to run if --ping-count exceeds this value (default: 10000)",
    )
    run.add_argument("--parallel", type=int, default=DEFAULT_PARALLEL, help="Number of concurrent worker threads")
    run.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_S, help="Per-request timeout in seconds")
    run.add_argument(
        "--x-ms-version",
        default=os.environ.get("X_MS_VERSION", DEFAULT_X_MS_VERSION),
        help=f"x-ms-version header value (default: {DEFAULT_X_MS_VERSION}; override via env X_MS_VERSION)",
    )
    run.add_argument(
        "--print-body",
        action="store_true",
        default=DEFAULT_PRINT_BODY,
        help="Print each response body (UTF-8) to stdout",
    )
    run.add_argument(
        "--log-dir",
        default=DEFAULT_LOG_DIR,
        help="Directory to write a timestamped log file (default: current directory)",
    )
    run.add_argument(
        "--no-log",
        action="store_true",
        help="Disable writing a timestamped log file",
    )
    run.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the final request URL and exit without sending requests",
    )
    run.add_argument(
        "--show-sas",
        action="store_true",
        help="Print full URL including SAS signature (WARNING: sensitive)",
    )

    conn_group = run.add_mutually_exclusive_group()
    conn_group.add_argument(
        "--reuse-connection",
        dest="reuse_connection",
        action="store_true",
        help="Reuse one HTTP connection per worker thread (keep-alive)",
    )
    conn_group.add_argument(
        "--no-reuse-connection",
        dest="reuse_connection",
        action="store_false",
        help="Disable connection reuse (sends Connection: close)",
    )
    parser.set_defaults(reuse_connection=DEFAULT_REUSE_CONNECTION)

    args = parser.parse_args(list(argv) if argv is not None else None)

    log_file_handle = None
    original_stdout = sys.stdout
    original_stderr = sys.stderr
    log_queue: Optional["queue.Queue[Optional[str]]"] = None
    logger_thread: Optional[threading.Thread] = None
    try:
        blob_original = getattr(args, "blob", None)
        args.blob_original = blob_original
        args.blob_randomized = False
        args.blob_randomized_per_request = False
        if isinstance(args.blob, str) and args.blob.strip() == "?":
            # Generate a fresh UUID for each ping request.
            args.blob_randomized_per_request = True

        if not args.no_log and not args.dry_run:
            ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
            log_dir = os.path.abspath(args.log_dir)
            os.makedirs(log_dir, exist_ok=True)
            log_path = os.path.join(log_dir, f"netlibping_{ts}.log")
            log_file_handle = open(log_path, "w", encoding="utf-8", newline="\n")
            sys.stdout = _TeeTextIO(original_stdout, log_file_handle)
            sys.stderr = _TeeTextIO(original_stderr, log_file_handle)
            print(f"LogFile: {log_path}")

        # Validate required fields: allow omitting CLI flags if defaults are set.
        if not args.account and not args.base_url:
            raise SystemExit("--account is required (or set DEFAULT_ACCOUNT / use --base-url)")
        if not args.container:
            raise SystemExit("--container is required (or set DEFAULT_CONTAINER)")
        if not args.blob:
            raise SystemExit("--blob is required (or set DEFAULT_BLOB)")

        if args.max_total_ping_count <= 0:
            raise SystemExit("--max-total-ping-count must be > 0")

        if args.ping_count <= 0:
            raise SystemExit("--ping-count/--count must be > 0")
        if args.parallel <= 0:
            raise SystemExit("--parallel must be > 0")

        total_planned = args.ping_count * args.parallel
        if total_planned > args.max_total_ping_count:
            raise SystemExit(
                "Total planned requests (ping_count * parallel) must be <= "
                + f"--max-total-ping-count ({args.max_total_ping_count}); got {total_planned}"
            )

        def build_url_for_blob(blob_name: str) -> str:
            return build_netlibping_url(
                account=args.account,
                container=args.container,
                blob=blob_name,
                base_url=args.base_url,
                scheme=args.scheme,
                endpoint_suffix=args.endpoint_suffix,
                sas=args.sas,
                ping_type=args.ping_type,
                ping_request_size=args.ping_request_size,
                ping_response_size=args.ping_response_size,
            )

        blob_for_header = args.blob
        if args.blob_randomized_per_request:
            blob_for_header = "RANDOM_BLOB"

        url = build_url_for_blob(str(blob_for_header))

        _print_run_header(args=args, url=url, total_planned=total_planned)

        if args.dry_run:
            total = total_planned
            print(f"URL: {_redact_url(url, show_sas=args.show_sas)}")
            print(f"x-ms-version: {args.x_ms_version}")
            print(f"Workers: {args.parallel}  PingCountPerWorker: {args.ping_count}  TotalPlanned: {total}")
            return 0

        # Single logging thread ensures each request's output is contiguous.
        log_queue = queue.Queue()
        logger_thread = threading.Thread(target=_logger_main, args=(log_queue,), name="pingpong-logger")
        logger_thread.start()

        user_agent = DEFAULT_USER_AGENT

        def worker_run(worker_index: int) -> List[PingResult]:
            worker_results: List[PingResult] = []
            per_worker = args.ping_count
            conn: Optional[http.client.HTTPConnection] = None
            if args.reuse_connection:
                seed_blob = args.blob
                if args.blob_randomized_per_request:
                    seed_blob = str(uuid.uuid4())
                seed_url = build_url_for_blob(str(seed_blob))
                conn = _create_reusable_connection(seed_url, timeout_s=args.timeout)
            try:
                for request_index in range(args.ping_count):
                    request_tag = f"w{worker_index}-r{request_index + 1}"
                    request_blob = args.blob
                    if args.blob_randomized_per_request:
                        request_blob = str(uuid.uuid4())
                    request_url = build_url_for_blob(str(request_blob))
                    result = _run_one(
                        request_url,
                        x_ms_version=args.x_ms_version,
                        timeout_s=args.timeout,
                        user_agent=f"{user_agent} worker={worker_index} request={request_tag}",
                        print_body=args.print_body,
                        log_queue=log_queue,
                        reuse_connection=args.reuse_connection,
                        http_connection=conn,
                        worker_index=worker_index,
                        worker_request_index=request_index,
                        worker_total_requests=per_worker,
                    )
                    worker_results.append(result)

                    # If the reusable connection broke, recreate it for subsequent requests.
                    if args.reuse_connection and conn is not None and result.status is None:
                        try:
                            conn.close()
                        except Exception:
                            pass
                        conn = _create_reusable_connection(request_url, timeout_s=args.timeout)

                return worker_results
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

        results: List[PingResult] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.parallel) as pool:
            futures = [pool.submit(worker_run, i) for i in range(args.parallel)]
            for f in concurrent.futures.as_completed(futures):
                results.extend(f.result())

        # Ensure all request logs are printed before summary output.
        if log_queue is not None and logger_thread is not None:
            log_queue.put(None)
            log_queue.join()
            logger_thread.join(timeout=5.0)

        elapsed = [r.elapsed_s for r in results]
        ok_count = sum(1 for r in results if r.ok)
        status_counts = {}
        for r in results:
            key = r.status if r.status is not None else "ERR"
            status_counts[key] = status_counts.get(key, 0) + 1

        print(f"URL: {_redact_url(url, show_sas=args.show_sas)}")
        print(
            f"Workers: {args.parallel}  PingCountPerWorker: {args.ping_count}  TotalPlanned: {total_planned}  TotalSent: {len(results)}"
        )
        print(f"OK: {ok_count}  Fail: {len(results) - ok_count}")
        print(f"StatusCounts: {status_counts}")

        if elapsed:
            print(
                "Latency(s): "
                + f"min={min(elapsed):.4f} "
                + f"p50={_percentile(elapsed, 50):.4f} "
                + f"p95={_percentile(elapsed, 95):.4f} "
                + f"max={max(elapsed):.4f} "
                + f"mean={statistics.mean(elapsed):.4f}"
            )

        row_e2e_us = [r.row_command_e2e_time_us for r in results if r.row_command_e2e_time_us is not None]
        rtt_cmd_only = [
            r.round_trip_network_command_only_time
            for r in results
            if r.round_trip_network_command_only_time is not None
        ]

        def print_us_percentiles(label: str, values: List[float]) -> None:
            if not values:
                return
            print(
                f"{label}(us): "
                + f"n={len(values)} "
                + f"p50={_percentile(values, 50):.1f} "
                + f"p95={_percentile(values, 95):.1f} "
                + f"p99={_percentile(values, 99):.1f}"
            )

        print_us_percentiles("RowCommandE2ETimeInUs", row_e2e_us)
        print_us_percentiles("RoundTripNetworkCommandOnlyTime", rtt_cmd_only)

        # Surface first error, if any.
        first_error = next((r for r in results if not r.ok and r.error), None)
        if first_error is not None:
            print(f"FirstError: {first_error.error}")
            if first_error.response_body:
                print("ErrorBody:\n" + first_error.response_body)

        return 0 if ok_count == len(results) else 2
    finally:
        # Best-effort shutdown of logger if we exited early.
        if log_queue is not None and logger_thread is not None and logger_thread.is_alive():
            try:
                log_queue.put(None)
                log_queue.join()
                logger_thread.join(timeout=2.0)
            except Exception:
                pass

        sys.stdout = original_stdout
        sys.stderr = original_stderr
        if log_file_handle is not None:
            try:
                log_file_handle.flush()
            except Exception:
                pass
            try:
                log_file_handle.close()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())

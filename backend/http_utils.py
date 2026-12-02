import json
import os
import ssl
import subprocess
import time
from email.message import Message
from typing import Any, Dict, Optional
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
MAX_RETRY_AFTER_SECONDS = 30.0

# Decky's bundled Python often cannot find the system CA store, so we point it at
# the usual Linux bundle locations explicitly instead of disabling verification.
_CA_BUNDLE_CANDIDATES = (
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/ca-certificates/extracted/tls-ca-bundle.pem",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
)

_CURL_STATUS_MARKER = "\n__POTATO_HTTP_STATUS__:"

_ssl_context: Optional[ssl.SSLContext] = None


class RateLimitError(Exception):
    pass


class RequestFailedError(Exception):
    pass


class CurlError(subprocess.SubprocessError):
    def __init__(self, returncode: int, output: str = "") -> None:
        super().__init__(f"curl exited with code {returncode}")
        self.returncode = returncode
        self.output = output


def _build_ssl_context() -> ssl.SSLContext:
    global _ssl_context
    if _ssl_context is not None:
        return _ssl_context
    context = ssl.create_default_context()
    for path in _CA_BUNDLE_CANDIDATES:
        if os.path.isfile(path):
            try:
                context.load_verify_locations(cafile=path)
                break
            except (OSError, ssl.SSLError):
                continue
    _ssl_context = context
    return context


def _retry_after_seconds(headers: Optional[Any]) -> Optional[float]:
    if headers is None:
        return None
    try:
        raw = headers.get("Retry-After")
    except Exception:
        return None
    if raw is None:
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    if value < 0:
        return None
    return min(value, MAX_RETRY_AFTER_SECONDS)


def _urlopen_body(request: Request, timeout: int) -> str:
    with urlopen(request, timeout=timeout, context=_build_ssl_context()) as response:
        return response.read().decode("utf-8")


def _curl_config_value(value: str) -> str:
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _curl_body(url: str, timeout: int, user_agent: str) -> str:
    # The URL (which may contain API keys) is passed through stdin, not argv,
    # so it is not visible to other processes.
    config = "\n".join(
        [
            f"url = {_curl_config_value(url)}",
            f"user-agent = {_curl_config_value(user_agent)}",
            'header = "Accept: application/json,text/plain,*/*"',
            'header = "Accept-Language: en-US,en;q=0.9"',
            'header = "Cache-Control: no-cache"',
            'header = "Referer: https://store.steampowered.com/"',
        ]
    )
    result = subprocess.run(
        [
            "curl",
            "-sSL",
            "--connect-timeout",
            str(max(2, min(timeout, 8))),
            "--max-time",
            str(max(3, timeout)),
            "-w",
            _CURL_STATUS_MARKER + "%{http_code}",
            "--config",
            "-",
        ],
        input=config.encode("utf-8"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=max(5, timeout + 5),
    )
    output = result.stdout.decode("utf-8", errors="replace")
    if result.returncode != 0:
        raise CurlError(result.returncode, result.stderr.decode("utf-8", errors="replace"))

    body, _, status_raw = output.rpartition(_CURL_STATUS_MARKER)
    try:
        status = int(status_raw.strip())
    except ValueError:
        return output
    if status >= 400:
        raise HTTPError(url, status, f"HTTP {status}", Message(), None)
    return body


_CURL_ERROR_CODES = {
    6: "dns_error",
    7: "network_unreachable",
    28: "timeout",
    35: "ssl_error",
    51: "ssl_error",
    58: "ssl_error",
    60: "ssl_error",
    77: "ssl_error",
}


def _classify_network_error(err: BaseException) -> str:
    if isinstance(err, json.JSONDecodeError):
        return "parse_error"
    if isinstance(err, (TimeoutError, subprocess.TimeoutExpired)):
        return "timeout"
    if isinstance(err, CurlError):
        return _CURL_ERROR_CODES.get(err.returncode, "network_or_parse_error")
    if isinstance(err, FileNotFoundError):
        return "network_or_parse_error"

    raw = str(getattr(err, "reason", err) or err).lower()
    if isinstance(err, ssl.SSLError) or "certificate verify failed" in raw:
        return "ssl_error"
    if "could not resolve host" in raw or "name or service not known" in raw or "nodename nor servname" in raw:
        return "dns_error"
    if "network is unreachable" in raw:
        return "network_unreachable"
    if "timed out" in raw or "timeout" in raw:
        return "timeout"
    return "network_or_parse_error"


def fetch_json_with_retry(
    url: str,
    *,
    timeout: int,
    user_agent: str,
    max_retries: int = 3,
    backoff_seconds: float = 0.6,
) -> Dict[str, Any]:
    body = fetch_text_with_retry(
        url,
        timeout=timeout,
        user_agent=user_agent,
        max_retries=max_retries,
        backoff_seconds=backoff_seconds,
    )
    try:
        return json.loads(body)
    except json.JSONDecodeError as err:
        raise RequestFailedError("parse_error") from err


def _fetch_once(url: str, timeout: int, user_agent: str) -> str:
    request = Request(
        url,
        headers={
            "User-Agent": user_agent,
            "Accept": "application/json,text/plain,*/*",
            "Accept-Language": "en-US,en;q=0.9",
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
            "Referer": "https://store.steampowered.com/",
        },
    )
    try:
        body = _urlopen_body(request, timeout=timeout)
    except HTTPError:
        # A real HTTP status: let the caller handle 429/4xx/5xx; curl would get the same answer.
        raise
    except (URLError, ssl.SSLError, OSError):
        # Transport-level failure (often a missing CA store in Decky's Python):
        # retry once through the system curl, which verifies certificates itself.
        return _curl_body(url, timeout, user_agent)
    if not body:
        return _curl_body(url, timeout, user_agent)
    return body


def fetch_text_with_retry(
    url: str,
    *,
    timeout: int,
    user_agent: str,
    max_retries: int = 3,
    backoff_seconds: float = 0.6,
) -> str:
    attempt = 0
    while True:
        try:
            return _fetch_once(url, timeout, user_agent)
        except HTTPError as err:
            if err.code in RETRYABLE_STATUS_CODES and attempt < max_retries:
                retry_after = _retry_after_seconds(err.headers)
                delay = retry_after if retry_after is not None else min(backoff_seconds * (2**attempt), 8.0)
                time.sleep(max(0.1, delay))
                attempt += 1
                continue

            if err.code == 429:
                raise RateLimitError("rate_limited") from err
            raise RequestFailedError(f"http_error_{err.code}") from err
        except (URLError, TimeoutError, OSError, ssl.SSLError, subprocess.SubprocessError) as err:
            if attempt < max_retries:
                delay = min(backoff_seconds * (2**attempt), 8.0)
                time.sleep(max(0.1, delay))
                attempt += 1
                continue
            raise RequestFailedError(_classify_network_error(err)) from err

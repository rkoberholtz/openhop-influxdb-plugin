from __future__ import annotations

from typing import Any
from urllib.parse import urlsplit, urlunsplit

import requests

from . import __version__
from .config import PluginConfig


class RepeaterAPIError(RuntimeError):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class RepeaterAPI:
    """Small authenticated client for the Repeater REST API."""

    def __init__(self, config: PluginConfig):
        self.base_url = config.repeater_url
        self.token = config.repeater_api_token
        self.verify = config.repeater_verify_tls
        self.timeout = config.request_timeout_seconds
        self.session = requests.Session()
        self.session.headers.update(self.headers())

    def headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json", "User-Agent": f"openhop-influxdb/{__version__}"}
        if self.token:
            headers["X-API-Key"] = self.token
        return headers

    def url(self, path: str) -> str:
        return f"{self.base_url}/{path.lstrip('/')}"

    def ws_url(self, path: str) -> str:
        parts = urlsplit(self.base_url)
        scheme = "wss" if parts.scheme == "https" else "ws"
        base_path = parts.path.rstrip("/")
        return urlunsplit((scheme, parts.netloc, f"{base_path}/{path.lstrip('/')}", "", ""))

    def get_raw(
        self, path: str, params: dict[str, Any] | None = None, timeout: float | None = None
    ) -> Any:
        try:
            response = self.session.get(
                self.url(path),
                params=params,
                timeout=timeout or self.timeout,
                verify=self.verify,
                allow_redirects=False,  # a redirect would carry X-API-Key to its target
            )
        except requests.RequestException as exc:
            raise RepeaterAPIError(f"GET {path} failed: {exc}") from exc
        if 300 <= response.status_code < 400:
            raise RepeaterAPIError(
                f"GET {path} was redirected (HTTP {response.status_code}); set repeater_url "
                "to the address the Repeater answers on",
                response.status_code,
            )
        if response.status_code == 401:
            raise RepeaterAPIError(
                f"GET {path} returned HTTP 401; set repeater_api_token to a valid API token",
                401,
            )
        if response.status_code >= 400:
            raise RepeaterAPIError(
                f"GET {path} returned HTTP {response.status_code}", response.status_code
            )
        try:
            return response.json()
        except ValueError as exc:
            raise RepeaterAPIError(f"GET {path} returned invalid JSON") from exc

    def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        """GET and unwrap the usual {success, data} envelope."""
        payload = self.get_raw(path, params)
        if isinstance(payload, dict) and "success" in payload:
            if payload.get("success") is not True:
                raise RepeaterAPIError(f"GET {path} failed: {payload.get('error') or 'unknown'}")
            return payload.get("data")
        if isinstance(payload, dict) and set(payload) == {"error"}:
            raise RepeaterAPIError(f"GET {path} failed: {payload['error']}")
        return payload

    def stream(self, path: str, headers: dict[str, str] | None = None, read_timeout: float = 60):
        merged = self.headers()
        merged["Accept"] = "text/event-stream"
        if headers:
            merged.update(headers)
        try:
            response = requests.get(
                self.url(path),
                headers=merged,
                stream=True,
                timeout=(self.timeout, read_timeout),
                verify=self.verify,
                allow_redirects=False,  # a redirect would carry X-API-Key to its target
            )
        except requests.RequestException as exc:
            raise RepeaterAPIError(f"GET {path} failed: {exc}") from exc
        if response.status_code >= 300:
            response.close()
            raise RepeaterAPIError(f"GET {path} returned HTTP {response.status_code}")
        return response

    def close(self) -> None:
        self.session.close()


def resolve_repeater_tag(stats: dict[str, Any]) -> str:
    config = stats.get("config") if isinstance(stats.get("config"), dict) else {}
    for candidate in (config.get("node_name"), stats.get("site_name"), stats.get("local_hash")):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return "repeater"

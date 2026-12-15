"""
Control a Toxiproxy proxy that sits between the worker and PostgreSQL.

Disabling the proxy closes its existing connections and refuses new
ones, a real network interruption rather than a mocked exception.
Enabling it restores connectivity.

Standard library only: the few HTTP calls needed do not justify a
client dependency.
"""

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, FrozenSet, Optional

TOXIPROXY_API_URL = "http://127.0.0.1:8474"
PROXY_NAME = "postgres"
PROXY_LISTEN = "0.0.0.0:15432"
PROXY_UPSTREAM = "host.docker.internal:5432"
HTTP_TIMEOUT = 5.0


def _accepted_listen_addresses(listen: str) -> FrozenSet[str]:
    """
    Return the listen values Toxiproxy may report for listen.

    Toxiproxy reports a submitted IPv4 wildcard (0.0.0.0) as the
    IPv6 wildcard ([::]). Both mean every interface on the same port.
    Any other host must match exactly.
    """
    host, _, port = listen.rpartition(":")
    if host in ("0.0.0.0", "[::]"):
        return frozenset({f"0.0.0.0:{port}", f"[::]:{port}"})
    return frozenset({listen})


class ToxiproxyController:
    """
    Create, inspect, disable and enable one Toxiproxy proxy.

    Every request has a bounded timeout. Unexpected HTTP and
    connectivity errors propagate. An existing proxy is validated,
    never silently accepted: a proxy pointing elsewhere, or carrying
    toxics, would make the tests run against the wrong environment.
    """

    def __init__(
        self,
        api_url: str = TOXIPROXY_API_URL,
        proxy_name: str = PROXY_NAME,
    ) -> None:
        self._api_url = api_url.rstrip("/")
        self._proxy_name = proxy_name
        self._proxy_path = "/proxies/" + urllib.parse.quote(
            proxy_name, safe=""
        )

    def _request(
        self,
        method: str,
        path: str,
        payload: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Send one request to the control API and decode its JSON body.

        Raises urllib.error.HTTPError for error statuses and
        urllib.error.URLError if the API cannot be reached.
        """
        data = None
        headers: Dict[str, str] = {}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"

        request = urllib.request.Request(
            self._api_url + path,
            data=data,
            headers=headers,
            method=method,
        )
        with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT) as response:
            body = response.read()

        decoded = json.loads(body)
        if not isinstance(decoded, dict):
            raise RuntimeError(
                f"Toxiproxy {method} {path} returned "
                f"{type(decoded).__name__}, expected a JSON object"
            )
        return decoded

    def get_proxy(self) -> Dict[str, Any]:
        """
        Return the proxy's current configuration.

        Raises urllib.error.HTTPError with code 404 if it does not
        exist.
        """
        return self._request("GET", self._proxy_path)

    def ensure_proxy(self) -> None:
        """
        Create the proxy if it is missing, then validate it.

        Only 404 means "missing". Any other error propagates. The
        enabled flag is not checked here: whether connectivity is on
        is test state, not configuration.
        """
        try:
            proxy = self.get_proxy()
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                raise
            proxy = self._request(
                "POST",
                "/proxies",
                {
                    "name": self._proxy_name,
                    "listen": PROXY_LISTEN,
                    "upstream": PROXY_UPSTREAM,
                    "enabled": True,
                },
            )

        self._validate(proxy)

    def disable(self) -> None:
        """Interrupt connectivity: drop connections, refuse new ones."""
        self._set_enabled(False)

    def enable(self) -> None:
        """Restore connectivity."""
        self._set_enabled(True)

    def _set_enabled(self, enabled: bool) -> None:
        proxy = self._request(
            "POST", self._proxy_path, {"enabled": enabled}
        )
        if proxy.get("enabled") is not enabled:
            raise RuntimeError(
                f"Toxiproxy proxy {self._proxy_name!r} reports "
                f"enabled={proxy.get('enabled')!r} after requesting "
                f"enabled={enabled!r}"
            )

    def _validate(self, proxy: Dict[str, Any]) -> None:
        """Raise RuntimeError unless proxy has the expected config."""
        problems = []

        if proxy.get("name") != self._proxy_name:
            problems.append(
                f"name is {proxy.get('name')!r}, "
                f"expected {self._proxy_name!r}"
            )

        if proxy.get("upstream") != PROXY_UPSTREAM:
            problems.append(
                f"upstream is {proxy.get('upstream')!r}, "
                f"expected {PROXY_UPSTREAM!r}"
            )

        accepted = _accepted_listen_addresses(PROXY_LISTEN)
        if proxy.get("listen") not in accepted:
            problems.append(
                f"listen is {proxy.get('listen')!r}, "
                f"expected one of {sorted(accepted)}"
            )

        toxics = proxy.get("toxics")
        if toxics != []:
            problems.append(f"toxics are {toxics!r}, expected none")

        if problems:
            raise RuntimeError(
                f"Toxiproxy proxy {self._proxy_name!r} is misconfigured: "
                + "; ".join(problems)
            )

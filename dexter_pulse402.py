"""Optional Pulse402 deployer reputation for leaderboard creators.

Does nothing unless PULSE402_API_KEY is set. The data is informational: it never
changes leaderboard membership, ranking or entry decisions.
"""
from __future__ import annotations

import logging
import os
import time
from typing import Any
from urllib.parse import quote

import requests

DEPLOYER_URL = "https://api.pulse402.com/v1/deployer/{wallet}"
FIELDS = ("n_launches", "n_graduated", "grad_rate", "serial_launcher", "risk_label")
TOP_CREATORS = 10
CACHE_TTL_SECONDS = 86400.0
REQUEST_TIMEOUT_SECONDS = 3.0
# The trader pauses new sessions while the leaderboard updates, so bound each pass.
PASS_BUDGET_SECONDS = 10.0

_cache: dict[str, tuple[float, dict[str, Any] | None]] = {}


def _fetch(wallet: str, api_key: str) -> dict[str, Any] | None:
    response = requests.get(
        DEPLOYER_URL.format(wallet=quote(wallet, safe="")),
        headers={"X-API-Key": api_key, "Accept": "application/json"},
        timeout=REQUEST_TIMEOUT_SECONDS,
        allow_redirects=False,  # never forward the key to another host
    )
    if response.status_code == 404:  # no recorded launches
        return None
    if response.status_code != 200:
        raise requests.HTTPError(response=response)
    payload = response.json()
    return {field: payload.get(field) for field in FIELDS}


def add_pulse402_reputation(leaderboard: dict[str, dict[str, Any]]) -> None:
    """Attach entry["pulse402"] to the top creators by performance score."""
    api_key = os.getenv("PULSE402_API_KEY", "").strip()
    if not api_key:
        return

    top = sorted(leaderboard.items(), key=lambda item: item[1]["performance_score"], reverse=True)
    deadline = time.monotonic() + PASS_BUDGET_SECONDS
    for creator, entry in top[:TOP_CREATORS]:
        now = time.monotonic()
        cached = _cache.get(creator)
        if cached is None or cached[0] <= now:
            if now >= deadline:
                continue  # fetched on a later pass
            try:
                data = _fetch(creator, api_key)
            except Exception as exc:
                # Log the status or exception type only: messages can echo the key.
                response = getattr(exc, "response", None)
                reason = f"HTTP {response.status_code}" if response is not None else type(exc).__name__
                logging.warning("Pulse402 lookup failed (%s); continuing without it.", reason)
                deadline = now  # no more requests this pass; cached entries still apply
                continue
            cached = _cache[creator] = (now + CACHE_TTL_SECONDS, data)
        if cached[1] is not None:
            entry["pulse402"] = dict(cached[1])


def format_pulse402(entry: dict[str, Any]) -> str:
    """One-line summary of an entry's Pulse402 data, or "" when it has none."""
    data = entry.get("pulse402")
    if not data:
        return ""
    rate = data.get("grad_rate")
    rate_text = f"{rate:.1%}" if isinstance(rate, (int, float)) else "n/a"
    serial = "yes" if data.get("serial_launcher") else "no"
    return (
        f"{data.get('risk_label') or 'n/a'}, launches={data.get('n_launches')}, "
        f"graduated={data.get('n_graduated')} ({rate_text}), serial={serial}"
    )

"""Shared Lighter Core policy. No credentials in this package."""

import json
import os
import stat
import urllib.parse
import urllib.request
from pathlib import Path

from sparkling_terms import API, NETWORK

UA = {"user-agent": "sparkling-lighter-fund/1.6"}
ENV = (
    Path(os.environ.get("SPARKLING_FUND_ENV") or f"~/.config/sparkling-lighter-fund/{NETWORK}.env")
    .expanduser()
    .absolute()
)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def request(path, auth=None, form=None, **params):
    url = API + path + ("?" + urllib.parse.urlencode(params) if params else "")
    data = urllib.parse.urlencode(form).encode() if form else None
    headers = dict(UA)
    if auth:
        headers["authorization"] = auth
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.build_opener(NoRedirect).open(req, timeout=15) as result:
        return json.load(result)


def credentials(path=ENV):
    path = Path(path).expanduser()
    if path.is_symlink():
        raise ValueError("Use a regular credentials file")
    if not path.exists():
        return None
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise PermissionError("Use a private credentials file owned by you with mode 600")
    with path.open() as f:
        kv = dict(line.strip().split("=", 1) for line in f if "=" in line and not line.startswith("#"))
    if kv.get("LIGHTER_NETWORK") != NETWORK:
        raise ValueError(f"Credentials must include LIGHTER_NETWORK={NETWORK}")
    return int(kv["LIGHTER_ACCOUNT_INDEX"]), int(kv["LIGHTER_API_KEY_INDEX"]), kv["LIGHTER_API_PRIVATE_KEY"]


def valid_until(account, now_ms, terms):
    for row in account.get("approved_integrators") or []:
        if (
            row["account_index"] == terms.integrator_account_index
            and row["approval_expiry"] > now_ms
            and min(row["max_perps_taker_fee"], row["max_perps_maker_fee"]) >= terms.perps_fee_ticks
        ):
            return row["approval_expiry"]
    return 0

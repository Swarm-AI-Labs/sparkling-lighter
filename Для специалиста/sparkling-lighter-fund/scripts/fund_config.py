"""Shared Lighter Core policy. No credentials in this package."""

import json
import os
import stat
import urllib.parse
import urllib.request
from pathlib import Path

from sparkling_terms import API, NETWORK

UA = {"user-agent": "sparkling-lighter-fund/1.10.0"}
ENV = Path(
    os.environ.get("SPARKLING_FUND_ENV") or f"~/.config/sparkling-lighter-fund/{NETWORK}.env"
).expanduser()
if not ENV.is_absolute():
    raise ValueError("SPARKLING_FUND_ENV must be an absolute path")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def quota_count(value):
    """Lighter may serialize a remaining volume count as a decimal string."""
    if type(value) is int and value >= 0:
        return value
    if isinstance(value, str) and 1 <= len(value) <= 20 and value.isascii() and value.isdecimal():
        return int(value)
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


def credential_fields(path):
    path = Path(path).expanduser()
    if not path.is_absolute():
        raise ValueError("Use an absolute credentials path")
    if path.is_symlink():
        raise ValueError("Use a regular credentials file")
    if not path.exists():
        return None
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise PermissionError("Use a private credentials file owned by you with mode 600")
    kv = {}
    with path.open() as f:
        for line in f:
            line = line.strip()
            if "=" not in line or line.startswith("#"):
                continue
            name, value = line.split("=", 1)
            if name in kv:
                raise ValueError("Duplicate credentials field")
            kv[name] = value
    if kv.get("LIGHTER_NETWORK") != NETWORK:
        raise ValueError(f"Credentials must include LIGHTER_NETWORK={NETWORK}")
    return kv


def credentials(path=ENV):
    return credentials_from_fields(credential_fields(path))


def credentials_from_fields(kv):
    if kv is None:
        return None
    return (
        int(kv["LIGHTER_ACCOUNT_INDEX"]),
        int(kv["LIGHTER_API_KEY_INDEX"]),
        kv["LIGHTER_API_PRIVATE_KEY"],
    )


def valid_until(account, now_ms, terms):
    for row in account.get("approved_integrators") or []:
        if (
            row["account_index"] == terms.integrator_account_index
            and row["approval_expiry"] > now_ms
            and min(row["max_perps_taker_fee"], row["max_perps_maker_fee"]) >= terms.perps_fee_ticks
        ):
            return row["approval_expiry"]
    return 0

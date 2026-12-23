"""EIP-191 wallet confirmation. No wallet key material enters the wizard."""

import base64
import ctypes
from html import escape
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import re
import secrets
import time
import webbrowser

from eth_account import Account
from eth_account.messages import encode_defunct
from eth_utils import to_checksum_address

from sparkling_terms import NETWORK


def verify_signature(address, message, signature):
    if not isinstance(signature, str) or not re.fullmatch(r"0x[0-9a-fA-F]{130}", signature):
        raise ValueError("Invalid wallet signature")
    recovered = Account.recover_message(encode_defunct(text=message), signature=signature)
    if recovered != to_checksum_address(address):
        raise ValueError("Unexpected signing wallet")
    return signature


def sign(address, message, timeout=180):
    """Serve one immutable, locally generated message on a temporary loopback origin."""
    address = to_checksum_address(address)
    path = "/" + secrets.token_urlsafe(32)
    nonce = secrets.token_urlsafe(24)
    signature = None
    page = f"""<!doctype html><html lang="ru"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Sparkling · Подпись кошельком</title>
<style nonce="{nonce}">body{{font:17px/1.5 system-ui;color:#091744;max-width:740px;margin:5vh auto;padding:18px;overflow-wrap:anywhere}}
pre{{white-space:pre-wrap;background:#e9f5ff;padding:18px;border-radius:16px}}button{{background:#0357cf;color:white;
border:none;font:inherit;padding:12px 20px;border-radius:24px;cursor:pointer}}</style>
<h1>Sparkling · {NETWORK}</h1><p>Проверьте адрес и сообщение в кошельке. Никому не передавайте ключ или сид-фразу.</p>
<b>{address}</b><pre>{escape(message)}</pre>
<button id="approve">Подписать в кошельке</button><p id="result" role="status"></p>
<script nonce="{nonce}">
const button=document.getElementById('approve'), statusLine=document.getElementById('result');
button.onclick=async()=>{{
  button.disabled=true;
  try {{
    if (!window.ethereum) throw Error('wallet');
    const [selected]=await window.ethereum.request({{method:'eth_requestAccounts'}});
    if (selected.toLowerCase()!=='{address.lower()}') throw Error('address');
    const sig=await window.ethereum.request({{method:'personal_sign',params:['0x{message.encode().hex()}',selected]}});
    const response=await fetch(location.pathname,{{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{signature:sig}}),redirect:'error'}});
    if (!response.ok) throw Error('signature');
    statusLine.textContent='Подпись проверена. Вернитесь в терминал для проверки результата операции.';
  }} catch (e) {{
    statusLine.textContent='Подпись не принята. Проверьте расширение кошелька, выбранный адрес и срок запроса.';
    button.disabled=false;
  }}
}};
</script></html>""".encode()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def setup(self):
            super().setup()
            self.connection.settimeout(3)

        def reply(self, status, data=b""):
            self.send_response(status)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", f"default-src 'none'; script-src 'nonce-{nonce}'; "
                             f"style-src 'nonce-{nonce}'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
            self.end_headers()
            self.wfile.write(data)

        def local(self):
            return self.path == path and self.headers.get("Host") == host

        def do_GET(self):
            if self.local():
                self.reply(200, page)
            else:
                self.reply(404)

        def do_POST(self):
            nonlocal signature
            if (not self.local() or self.headers.get("Origin") != origin
                    or self.headers.get("Content-Type") != "application/json"):
                return self.reply(403)
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 256:
                    return self.reply(400)
                value = json.loads(self.rfile.read(size))
                candidate = verify_signature(address, message, value["signature"])
            except Exception:
                return self.reply(400)
            if time.monotonic() >= end:
                return self.reply(408)
            signature = candidate
            self.reply(200)

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        server.timeout = 0.5
        host = f"127.0.0.1:{server.server_port}"
        origin = "http://" + host
        end = time.monotonic() + timeout
        print(f"Откройте на этом компьютере в браузере с кошельком: {origin}{path}")
        webbrowser.open(origin + path)
        while signature is None and time.monotonic() < end:
            server.handle_request()
    if not signature:
        raise SystemExit("Время подписи истекло. Запрос не отправлен.")
    return signature


def signed_payload(result, owner, expected_kind, expected):
    # The pinned SDK's high-level helper takes a raw wallet key. Consume the same
    # native messageToSign and release all four allocations exactly once.
    from lighter.signer_client import SignedTxResponse, decode_and_free

    if not isinstance(result, SignedTxResponse):
        raise SystemExit("Некорректный ответ библиотеки подписи.")

    error, payload, digest, message = map(decode_and_free, (
        result.err, result.txInfo, result.txHash, result.messageToSign,
    ))
    if error or not all((payload, digest, message)) or result.txType != expected_kind:
        raise SystemExit("Не удалось подготовить сообщение Lighter.")
    tx = json.loads(payload)
    if any(tx.get(k) != v for k, v in expected.items()) or tx.get("L1Sig"):
        raise SystemExit("Параметры подписи не совпадают с запросом.")
    tx["L1Sig"] = sign(owner, message)
    if tx["ExpiredAt"] <= time.time() * 1000:
        raise SystemExit("Истёк срок операции Lighter. Запрос не отправлен.")
    return result.txType, json.dumps(tx), digest, None


async def change_api_key(client, owner, new_pubkey, api_key_index, before_send):
    result = client.signer.SignChangePubKey(
        ctypes.c_char_p(new_pubkey.encode()), 0, client.DEFAULT_NONCE, api_key_index, client.account_index,
    )
    kind, payload, digest, _ = signed_payload(result, owner, 8, {
        "AccountIndex": client.account_index, "ApiKeyIndex": api_key_index,
        "PubKey": base64.b64encode(bytes.fromhex(new_pubkey.removeprefix("0x"))).decode(),
    })
    before_send()
    response = await client.send_tx(tx_type=kind, tx_info=payload)
    if getattr(response, "tx_hash", None) != digest:
        raise SystemExit("Не удалось подтвердить регистрацию. Сверьте ключ на Lighter.")
    return response, None


def sign_approve_integrator(client, owner, integrator_account_index, nonce, api_key_index,
                            max_perps_taker_fee, max_perps_maker_fee, max_spot_taker_fee,
                            max_spot_maker_fee, approval_expiry):
    result = client.signer.SignApproveIntegrator(
        integrator_account_index, max_perps_taker_fee, max_perps_maker_fee, max_spot_taker_fee,
        max_spot_maker_fee, approval_expiry, 0, nonce, api_key_index, client.account_index,
    )
    return signed_payload(result, owner, 45, {
        "AccountIndex": client.account_index, "ApiKeyIndex": api_key_index, "Nonce": nonce,
        "IntegratorAccountIndex": integrator_account_index, "ApprovalExpiry": approval_expiry,
        "MaxPerpsTakerFee": max_perps_taker_fee, "MaxPerpsMakerFee": max_perps_maker_fee,
        "MaxSpotTakerFee": max_spot_taker_fee, "MaxSpotMakerFee": max_spot_maker_fee,
    })

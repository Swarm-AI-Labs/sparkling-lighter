"""Ephemeral wallets and local fixtures only. No account or transaction reaches a venue."""
import asyncio
import contextlib
import io
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch
from urllib import request, error, parse

from eth_account import Account
from eth_account.messages import encode_defunct
import lighter

import key_limits
import onboard
import owner_wallet
from sparkling_lighter import SignerClient
from sparkling_terms import API, CHAIN_ID

INDEX, SLOT = 12345, 103
PUBLIC = "02" + "ab" * 32
SCHNORR = "ab" * 40
ADDRESS = key_limits.registered_as(PUBLIC)


def signature(wallet, message):
    return wallet.sign_message(encode_defunct(text=message)).signature.to_0x_hex()


class OwnerTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_messages_signed_only_by_wallet(self):
        wallet = Account.create()
        key, public, err = lighter.create_api_key()
        self.assertFalse(err)
        client = lighter.SignerClient(url=API, chain_id=CHAIN_ID, account_index=INDEX, api_private_keys={SLOT: key})
        client.DEFAULT_NONCE = 0  # Never ask Lighter for a nonce in this offline test.
        self.addAsyncCleanup(client.close)
        seen = []

        def confirm(address, message):
            self.assertEqual(address, wallet.address)
            seen.append(message)
            return owner_wallet.verify_signature(address, message, signature(wallet, message))

        async def submit(tx_type, tx_info):
            self.assertEqual(tx_type, 54)
            self.assertTrue(seen[0].startswith("Register Lighter Account"))
            self.assertIn(public, seen[0])
            self.assertEqual(json.loads(tx_info)["L1Sig"], signature(wallet, seen[0]))
            raise RuntimeError("offline")

        client.send_tx = AsyncMock(side_effect=submit)
        with patch.object(owner_wallet, "sign", side_effect=confirm):
            with self.assertRaisesRegex(RuntimeError, "offline"):
                await owner_wallet.change_api_key(client, wallet.address, public, SLOT, Mock())
            kind, payload, digest, err = owner_wallet.sign_approve_integrator(
                client, wallet.address, 3333, 7, SLOT, 50, 50, 0, 0, int(time.time() * 1000) + 86400000,
            )
        client.send_tx.assert_awaited_once()
        self.assertTrue(seen[1].startswith("Approve Integrator"))
        self.assertIn(f"chainId: 0x{CHAIN_ID:016x}", seen[1])
        self.assertEqual(json.loads(payload)["L1Sig"], signature(wallet, seen[1]))
        self.assertTrue(digest)
        self.assertEqual(kind, 45)
        self.assertIsNone(err)

    async def test_trading_client_cannot_move_funds(self):
        client = object.__new__(SignerClient)
        for method in ("withdraw", "transfer", "transfer_same_master_account"):
            with self.assertRaises(PermissionError):
                getattr(client, "sign_" + method)()
            with self.assertRaises(PermissionError):
                await getattr(client, method)()

    async def test_low_fee_cap_stops_before_registration(self):
        with patch.object(onboard.sys.stdin, "isatty", return_value=True), patch.object(
            onboard, "get", return_value=dict(code=200, max_integrator_perps_maker_fee=10)
        ), patch.object(onboard, "saved") as saved, contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(SystemExit, "10 тиков"):
                await onboard.main([])
            saved.assert_not_called()

    def test_owner_address_only(self):
        owner = Account.create()
        with patch("builtins.input", return_value=owner.address), patch.object(
            onboard, "get", return_value={"code": 200, "sub_accounts": [{"index": 22}, {"index": 17}]}
        ):
            self.assertEqual(onboard.wallet(), (owner.address, 17))
        with patch("builtins.input", return_value="0x" + "0" * 64), patch.object(onboard, "get") as get:
            with self.assertRaises(SystemExit):
                onboard.wallet()
            get.assert_not_called()

    def test_loopback_rejects_bad_origin_wallet_and_message(self):
        wallet = Account.create()
        message = "Synthetic message\nline 2"
        valid = signature(wallet, message)
        result = []
        opener = request.build_opener(request.ProxyHandler({}))

        def interact(url):
            origin = "http://" + parse.urlparse(url).netloc
            with opener.open(url, timeout=3) as reply:
                page = reply.read().decode()
                result.append("personal_sign" in page and message.encode().hex() in page and wallet.address in page)
            for signer, body, site in [(wallet, message, "https://example.org"),
                                       (Account.create(), message, origin), (wallet, "wrong", origin),
                                       (wallet, message, origin)]:
                data = json.dumps({"signature": signature(signer, body)}).encode()
                req = request.Request(url, data=data, headers={"Origin": site, "Content-Type": "application/json"})
                try:
                    with opener.open(req, timeout=3) as response:
                        result.append(response.status)
                except error.HTTPError as e:
                    result.append(e.code)
                    e.close()

        threads = []

        def launch(url):
            threads.append(threading.Thread(target=interact, args=(url,)))
            threads[-1].start()

        with patch.object(owner_wallet.webbrowser, "open", side_effect=launch), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(owner_wallet.sign(wallet.address, message, timeout=6), valid)
        threads[0].join(3)
        self.assertEqual(result, [True, 403, 400, 400, 200])


class LimitsTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.check_client.return_value = None
        self.client.create_auth_token_with_expiry.return_value = ("fixture", None)
        self.empty = dict(market_ids=[], series=[], allowed_ips=[], valid_until=0)
        self.limits = key_limits.policy("0,1", "192.0.2.1,2001:db8::1", "1", 100)
        self.owner = Account.create()
        self.sign = Mock(side_effect=lambda address, text: signature(self.owner, text))

    def row(self, limits):
        return dict(code=200, api_keys=[dict(account_index=INDEX, api_key_index=SLOT,
                                            public_key="0x" + ADDRESS, key_type=1, restrictions=limits)])

    def test_invalid_or_missing_limits(self):
        for args in [("", "192.0.2.1", "1"), ("0", "", "2"), ("1", "192.0.2.1/24", "3"),
                     ("1", "192.0.2.1", "181"), ("0,0", "192.0.2.1", "90"), ("1", "192.0.2.1", "0"),
                     (",".join(map(str, range(17))), "192.0.2.1", "20")]:
            with self.assertRaises(ValueError):
                key_limits.policy(*args, 100)
        with self.assertRaises(SystemExit):
            key_limits.read(self.client, Mock(return_value=self.row(None)), INDEX, SLOT)

    def test_exact_restriction_message(self):
        form = key_limits.signed_form(INDEX, SLOT, PUBLIC, self.limits, 100, self.owner.address, self.sign)
        text = (
            "Set API Key Restrictions\n\naccount index: 0x0000000000003039\napi key index: 0x0000000000000067\n"
            f"pubkey: 0x{PUBLIC}\nmarket ids: [0,1]\nseries: []\n"
            'allowed ips: ["192.0.2.1","2001:db8::1"]\nvalid until: 0x00000000000151e4\n'
            f"timestamp: 0x0000000000000064\nchainId: 0x{CHAIN_ID:016x}\nOnly sign this message for a trusted client!"
        )
        self.sign.assert_called_once_with(self.owner.address, text)
        self.assertEqual(form["signature"], signature(self.owner, text))
        self.assertEqual(form["market_ids"], "[0,1]")
        self.assertEqual(form["allowed_ips"], '["192.0.2.1","2001:db8::1"]')

    def configure(self, api, **kwargs):
        with patch("builtins.input", side_effect=["LIMIT", "0,1", "192.0.2.1,2001:db8::1", "1", str(SLOT)]), \
                patch.object(time, "sleep"), patch.object(time, "time", return_value=100), \
                contextlib.redirect_stdout(io.StringIO()):
            key_limits.configure(self.client, api, INDEX, SLOT, Mock(), self.sign, owner=self.owner.address, **kwargs)

    def test_restrictions_rechecked_before_and_after_post(self):
        api = Mock(side_effect=[self.row(self.empty), self.row(self.empty), dict(code=200),
                                self.row(self.empty), self.row(self.limits)])
        self.configure(api)
        self.assertEqual(api.call_args_list[2].args, ("/api/v1/setApiKeyRestrictions", None))
        self.assertEqual(api.call_args_list[2].kwargs["form"]["public_key"], ADDRESS)
        self.assertEqual(api.call_count, 5)

    def test_divergence_does_not_report_success(self):
        api = Mock(side_effect=[self.row(self.empty), self.row(self.empty), dict(code=200)] + [self.row(self.empty)] * 5)
        with self.assertRaises(SystemExit):
            self.configure(api)
        self.assertEqual(sum(call.args[0].endswith("Restrictions") for call in api.call_args_list), 1)

    def test_concurrent_change_cancels_write(self):
        api = Mock(side_effect=[self.row(self.empty), self.row(self.limits)])
        with self.assertRaises(SystemExit):
            self.configure(api)
        self.assertEqual(api.call_count, 2)

    def test_status_and_configured_keys_are_read_only(self):
        for limits, readonly in [(self.empty, True), (self.limits, True), (self.limits, False)]:
            api = Mock(return_value=self.row(limits))
            if readonly and not limits["market_ids"]:
                with self.assertRaisesRegex(SystemExit, "Защита"):
                    self.configure(api, readonly=True)
            else:
                self.configure(api, readonly=readonly)
            self.assertEqual(api.call_count, 1)
        self.sign.assert_not_called()

    def test_pre_registration_rejects_failure_or_changed_slot(self):
        for changed in (True, False):
            api = Mock(return_value=dict(code=400))
            before = Mock(side_effect=SystemExit if changed else None)
            with patch.object(key_limits, "prompt_policy", return_value=self.limits), self.assertRaises(SystemExit):
                key_limits.preauthorize(api, INDEX, SLOT, PUBLIC, self.owner.address, self.sign, before)
            self.assertEqual(api.call_count, int(not changed))

    def test_enrollment_needs_owner_and_rejects_drift(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as root, patch("builtins.print"), patch.object(time, "time", return_value=100):
            args = Path(root), INDEX, SLOT, PUBLIC, self.limits
            with self.assertRaises(ValueError):
                key_limits.check_pin(*args)
            with patch("builtins.input", return_value=""), self.assertRaises(SystemExit):
                key_limits.check_pin(*args, enroll=True)
            with patch("builtins.input", return_value="CONFIRM"):
                key_limits.check_pin(*args, enroll=True)
            key_limits.check_pin(*args)
            with self.assertRaises(ValueError):
                key_limits.check_pin(*args[:-1], {**self.limits, "valid_until": 200})

    def test_private_and_public_websockets_refuse_redirects(self):
        import feed
        import market_data
        from websockets.datastructures import Headers
        from websockets.exceptions import InvalidStatus
        from websockets.http11 import Response
        for connection in (feed.connect, market_data.NoRedirectSocket):
            for code in (301, 302, 307, 308):
                err = InvalidStatus(Response(code, "Redirect", Headers({"Location": "wss://example.invalid/"})))
                self.assertIs(connection("wss://example.org/").process_redirect(err), err)

    def test_owner_policy_before_registration_and_authenticated_confirmation(self):
        import asyncio
        import os
        from pathlib import Path
        import tempfile
        self.client.close = AsyncMock()
        self.client.check_client.return_value = None
        self.client.create_auth_token_with_expiry.return_value = ("fixture", None)
        calls = []

        def exchange(path, auth, **kwargs):
            if path.endswith("/setApiKeyRestrictions"):
                self.assertIsNone(auth)
                self.assertEqual(kwargs["form"]["public_key"], PUBLIC)
                calls.append("policy")
                return dict(code=200)
            self.assertTrue(path.endswith("/apikeys"))
            self.assertEqual(auth, "fixture")
            calls.append("verify")
            return self.row(self.limits)

        async def change(*args, **kwargs):
            kwargs["before_send"]()
            calls.append("register")
            return Mock(code=200), None

        with (
            tempfile.TemporaryDirectory() as root,
            patch.dict(os.environ, SPARKLING_STATE_DIR=root),
            patch.object(onboard, "ENV", Path(root) / "key.env"),
            patch.object(onboard, "wallet", return_value=(self.owner.address, INDEX)),
            patch.object(onboard, "account", return_value={}),
            patch.object(onboard, "approval", return_value=None),
            patch.object(onboard, "available_keys", return_value={"code": 200, "api_keys": []}),
            patch.object(onboard, "free_slot", return_value=SLOT),
            patch.object(onboard, "authed", side_effect=exchange),
            patch.object(owner_wallet, "change_api_key", side_effect=change),
            patch.object(owner_wallet, "sign", self.sign),
            patch.object(key_limits, "prompt_policy", return_value=self.limits),
            patch.object(lighter, "SignerClient", return_value=self.client),
            patch.object(lighter, "create_api_key", return_value=("fixture", PUBLIC, None)),
            patch("builtins.input", return_value=str(INDEX)),
            patch.object(time, "sleep"),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            os.environ.pop("SPARKLING_FUND_ENV", None)
            asyncio.run(onboard.register())
        self.assertEqual(calls, ["policy", "register", "verify"])

    def test_approval_does_not_weaken_a_bot_key(self):
        with patch.object(onboard, "authed", return_value=self.row(self.limits)) as api, self.assertRaises(SystemExit):
            onboard.check_approval_key(self.client, INDEX, SLOT)
        self.assertEqual(api.call_count, 1)

    def test_schnorr_and_ecdsa_records_are_told_apart(self):
        for public, kind in ((SCHNORR, 0), (ADDRESS, 1)):
            row = self.row(self.limits)
            row["api_keys"][0].update(public_key=public, key_type=kind)
            self.assertEqual(key_limits.parse(row, INDEX, SLOT)[0], public)
            row["api_keys"][0]["key_type"] = 1 - kind
            with self.assertRaises(ValueError):
                key_limits.parse(row, INDEX, SLOT)

    def test_registered_address_matches_the_native_library(self):
        # The library compares this same address with /apikeys in check_client().
        key, public, _ = lighter.create_api_key()
        self.assertEqual(len(public.removeprefix("0x")), 66)
        point = Account.from_key(key)._key_obj.public_key
        self.assertEqual(point.to_compressed_bytes().hex(), public.lower().removeprefix("0x"))
        # A wallet address of the same key must differ: Lighter prefixes the hash.
        self.assertNotEqual(key_limits.registered_as(public.lower().removeprefix("0x")),
                            point.to_address().removeprefix("0x"))

    def test_schnorr_key_cannot_be_registered(self):
        post = Mock()
        with self.assertRaises(SystemExit):
            key_limits.preauthorize(post, INDEX, SLOT, SCHNORR, self.owner.address, self.sign, Mock(), self.limits)
        post.assert_not_called()

    def rotation(self, root, public, answer="SAME"):
        """Rotate slot 100 whose key is `public`. Returns the saved policy, the register mock and the output."""
        old, new = Mock(), Mock()
        old.create_auth_token_with_expiry.return_value = ("fixture", None)
        new.check_client.return_value = None
        new.close = AsyncMock()
        limits = {**self.limits, "valid_until": int(time.time()) + 86400}
        row = self.row(limits)
        row["api_keys"][0].update(public_key=public, api_key_index=100, key_type=int(len(public) == 40))
        register = AsyncMock(return_value=((INDEX, SLOT, "fixture"), self.owner.address))
        out = io.StringIO()
        with (
            patch.object(onboard, "ENV", Path(root) / "mainnet.env"),
            patch.object(onboard, "authed", return_value=row),
            patch.object(onboard, "register", register),
            patch.object(onboard, "check_policy") as policy,
            patch.object(lighter, "SignerClient", return_value=new),
            patch("builtins.input", return_value=answer),
            contextlib.redirect_stdout(out),
        ):
            asyncio.run(onboard.rotate(old, INDEX, 100))
        return policy, register, out.getvalue(), limits

    def test_rotation_keeps_limits_and_the_old_file(self):
        with tempfile.TemporaryDirectory() as root:
            policy, register, out, limits = self.rotation(root, SCHNORR)
            kwargs = register.call_args.kwargs
            self.assertEqual(kwargs["path"], Path(root) / "mainnet-ecdsa.env")
            self.assertEqual(kwargs["replacing"], INDEX)
            self.assertTrue(key_limits.same_policy(kwargs["limits"], limits))
            self.assertEqual(policy.call_args.args[1:], (INDEX, SLOT))
            self.assertIn("mainnet-ecdsa.env", out)
            self.assertNotIn("fixture", out)
            self.assertEqual(list(Path(root).iterdir()), [])
            _, register, _, _ = self.rotation(root, SCHNORR, "LIMIT")
            self.assertIsNone(register.call_args.kwargs["limits"])
            with self.assertRaises(SystemExit):
                self.rotation(root, SCHNORR, "")

    def test_rotation_of_an_ecdsa_key_does_nothing(self):
        with tempfile.TemporaryDirectory() as root:
            _, register, _, _ = self.rotation(root, ADDRESS)
        register.assert_not_called()

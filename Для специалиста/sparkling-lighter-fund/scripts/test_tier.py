"""Offline regression tests. Run with python3 -B scripts/test_tier.py."""

import asyncio
import contextlib
import io
import os
from pathlib import Path
import tempfile
import sys
import unittest
from sparkling_terms import load

TEST_ID, TEST_FEE = load().integrator_account_index, load().perps_fee_ticks
from unittest.mock import AsyncMock, Mock, patch

import onboard as o

INDEX = 12345
GET = "/api/v1/accountLimits"


def limits(tier):
    return {
        "code": 200,
        "user_tier": tier,
        "user_tier_name": tier,
        "current_maker_fee_tick": 40,
        "current_taker_fee_tick": 100 if tier == "plus" else 280,
    }


class TestTier(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.enter(patch.dict(os.environ, SPARKLING_STATE_DIR=str(self.root)))
        os.environ.pop("SPARKLING_FUND_ENV", None)
        self.enter(patch.object(o, "ENV", self.root / "test.env"))
        self.client_state = {
            "approved_integrators": [
                dict(
                    account_index=TEST_ID,
                    approval_expiry=4000000000000,
                    max_perps_taker_fee=TEST_FEE,
                    max_perps_maker_fee=TEST_FEE,
                )
            ]
        }
        self.enter(patch.object(o, "account", return_value=self.client_state))
        self.enter(patch.object(o, "check_fee_limits"))
        self.api = self.enter(patch.object(o, "authed"))
        self.confirm = self.enter(patch("builtins.input", return_value=str(INDEX)))
        self.enter(patch.object(o.time, "sleep"))
        self.enter(patch.object(o.sys.stdin, "isatty", return_value=True))
        self.output = self.enter(contextlib.redirect_stdout(io.StringIO()))
        self.client = Mock()
        self.enter(patch.object(o.owner_wallet, "sign_approve_integrator", self.client.sign_approve_integrator))
        self.client.change_api_key = self.enter(patch.object(o.owner_wallet, "change_api_key"))
        self.permissions = self.enter(patch.object(o, "check_policy"))
        self.guard = self.enter(patch.object(o, "check_approval_key"))
        self.pre = self.enter(patch.object(o.key_limits, "preauthorize", return_value=("public", {})))
        self.checked = self.enter(patch.object(o.key_limits, "confirm"))
        self.client.create_auth_token_with_expiry.return_value = ("test-token", None)
        self.client.close = AsyncMock()
        self.client.check_client.return_value = None
        self.client.nonce_manager.async_next_nonce = AsyncMock(return_value=(100, 7))

    def enter(self, ctx):
        value = ctx.__enter__()
        self.addCleanup(ctx.__exit__, None, None, None)
        return value

    def change(self, *answers):
        self.api.side_effect = answers
        o.check_tier(self.client, INDEX, 100)

    def test_preserves_eligible_tiers(self):
        for tier in ("plus", "advanced", "advanced_3", "premium", "premium_1"):
            with self.subTest(tier=tier):
                self.api.reset_mock()
                self.change(limits(tier))
                self.api.assert_called_once_with(GET, "test-token", account_index=INDEX)
        self.confirm.assert_not_called()

    def test_standard_unknown_and_unreadable_tier(self):
        for reply in [
            limits("standard"),
            limits("std"),
            limits("builder"),
            limits("other"),
            limits("advanced_fake"),
            limits(None),
            {},
            {"code": 23000},
        ]:
            self.api.reset_mock()
            with self.assertRaises(SystemExit):
                self.change(reply)
            self.assertEqual(self.api.call_count, 1)
        self.confirm.assert_not_called()

    def test_old_tier_command_disabled(self):
        with self.assertRaises(SystemExit):
            asyncio.run(o.main(["--plus"]))
        self.api.assert_not_called()

    def test_ineligible_before_approval(self):
        self.api.return_value = limits("standard")
        with (
            patch("lighter.SignerClient", return_value=self.client),
            patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
        ):
            with self.assertRaises(SystemExit):
                asyncio.run(o.main([]))
        self.confirm.assert_not_called()
        self.client.sign_approve_integrator.assert_not_called()
        self.client.send_tx.assert_not_called()

    def test_expiring_approval_and_zero_quota_are_visible(self):
        import time

        self.api.return_value = dict(limits("plus"), volume_quota_remaining=0)
        self.client_state["approved_integrators"][0]["approval_expiry"] = int(time.time() * 1000) + o.DAY_MS
        with (
            patch("lighter.SignerClient", return_value=self.client),
            patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
        ):
            asyncio.run(o.main(["--status"]))
        self.assertIn("within 14 days", self.output.getvalue())
        self.assertIn("volume quota remaining: 0", self.output.getvalue())
        self.client.sign_approve_integrator.assert_not_called()

    def approve(self):
        with patch.dict(os.environ, SPARKLING_FUND_ENV=str(self.root / "owner.env")):
            asyncio.run(o.main(["--approve"]))

    def test_approval_keeps_tier(self):
        sdk = Mock()
        sdk.SignerClient.return_value = self.client
        self.client.sign_approve_integrator.return_value = (1, "fixture", "digest", None)
        self.client.send_tx = AsyncMock(return_value=Mock(code=200, tx_hash="digest"))
        receipt = dict(code=200, hash="digest", account_index=INDEX, api_key_index=100, nonce=7, status=2)
        self.api.side_effect = [
            limits("advanced"),
            {**receipt, "status": 1},
            receipt,
            dict(code=200, nonce=7),
            dict(code=200, nonce=8),
        ]
        self.confirm.side_effect = ["APPROVE"]
        with (
            patch.dict(sys.modules, {"lighter": sdk}),
            patch.object(o, "wallet", return_value=("fixture", INDEX)),
            patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
            patch.object(o, "account", side_effect=[{}, {}, {}, self.client_state, self.client_state]),
        ):
            self.approve()
        self.client.send_tx.assert_awaited_once_with(tx_type=1, tx_info="fixture")
        self.permissions.assert_not_called()
        self.guard.assert_called_once()
        kw = self.client.sign_approve_integrator.call_args.kwargs
        self.assertEqual((kw["api_key_index"], kw["nonce"]), (100, 7))
        with o.exclusive_slot(INDEX, 100) as (_, _, floor):
            self.assertEqual(floor, 8)
        self.assertEqual(
            (
                kw["integrator_account_index"],
                kw["max_perps_taker_fee"],
                kw["max_perps_maker_fee"],
                kw["max_spot_maker_fee"],
                kw["max_spot_taker_fee"],
            ),
            (TEST_ID, TEST_FEE, TEST_FEE, 0, 0),
        )
        self.assertIn("Разрешение подтверждено", self.output.getvalue())

    def test_parallel_limit_increase_blocks_signature(self):
        changed = dict(
            approved_integrators=[
                dict(account_index=TEST_ID, max_spot_taker_fee=10, approval_expiry=4000000000000)
            ]
        )
        self.api.return_value = limits("advanced")
        self.confirm.return_value = "APPROVE"
        with (
            patch("lighter.SignerClient", return_value=self.client),
            patch.object(o, "wallet", return_value=("fixture", INDEX)),
            patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
            patch.object(o, "account", side_effect=[{}, changed]),
            self.assertRaisesRegex(SystemExit, "terms changed"),
        ):
            self.approve()
        self.client.sign_approve_integrator.assert_not_called()
        self.client.send_tx.assert_not_called()

    def test_approval_requires_correlated_execution_and_nonce(self):
        self.client.sign_approve_integrator.return_value = (1, "fixture", "digest", None)
        self.client.send_tx = AsyncMock(return_value=Mock(code=200, tx_hash="digest"))
        self.confirm.return_value = "APPROVE"
        receipt = dict(code=200, hash="digest", account_index=INDEX, api_key_index=100, nonce=7, status=2)
        for override in (
            dict(status=0),
            dict(hash="other"),
            dict(account_index=INDEX + 1),
            dict(api_key_index=101),
            dict(nonce=8),
            {},
        ):
            with self.subTest(override=override):
                self.api.side_effect = [limits("advanced"), {**receipt, **override}, dict(code=500)]
                with (
                    patch("lighter.SignerClient", return_value=self.client),
                    patch.object(o, "wallet", return_value=("fixture", INDEX)),
                    patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
                    patch.object(o, "account", side_effect=[{}, {}, {}, self.client_state]),
                    self.assertRaises(SystemExit),
                ):
                    self.approve()
                with contextlib.closing(o.Ledger(INDEX, None)) as ledger:
                    self.assertEqual(ledger.load_pending(100)[1], 0)
                    self.assertEqual(ledger.pending(100), {"digest": 7})
                    ledger.resolve(["digest"])

    def test_approval_lost_ack_retains_marker(self):
        self.client.sign_approve_integrator.return_value = (1, "fixture", "digest", None)
        self.client.send_tx = AsyncMock(side_effect=TimeoutError)
        self.api.return_value = limits("advanced")
        self.confirm.return_value = "APPROVE"
        with (
            patch("lighter.SignerClient", return_value=self.client),
            patch.object(o, "wallet", return_value=("fixture", INDEX)),
            patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
            patch.object(o, "account", return_value={}),
            self.assertRaises(TimeoutError),
        ):
            self.approve()
        with contextlib.closing(o.Ledger(INDEX, None)) as ledger:
            self.assertEqual(ledger.pending(100), {"digest": 7})
        with self.assertRaises(SystemExit), o.exclusive_slot(INDEX, 100):
            self.fail("Approval key must remain blocked")

    def test_approval_excludes_unresolved_key_and_stale_nonce(self):
        for reason in ("pending", "accepted", "floor"):
            with self.subTest(reason=reason):
                with o.exclusive_slot(INDEX, 100) as (ledger, _, _):
                    if reason == "floor":
                        ledger.settle(100, {}, 8)
                    else:
                        ledger.mark(["fixture"], 100, [7])
                        if reason == "accepted":
                            ledger.acknowledge(100, ["fixture"], 0)
                self.api.return_value = limits("advanced")
                self.confirm.return_value = "APPROVE"
                with (
                    patch("lighter.SignerClient", return_value=self.client),
                    patch.object(o, "wallet", return_value=("fixture", INDEX)),
                    patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
                    patch.object(o, "account", return_value={}),
                    self.assertRaises(SystemExit),
                ):
                    self.approve()
                self.client.sign_approve_integrator.assert_not_called()
                with contextlib.closing(o.Ledger(INDEX, None)) as ledger:
                    if reason == "pending":
                        self.assertEqual(ledger.pending(100), {"fixture": 7})
                        ledger.resolve(["fixture"])
                    if reason == "accepted":
                        self.assertEqual(ledger.load_pending(100)[0], {"fixture": 7})
                        ledger.settle(100, {"fixture": 7}, 0)

    def test_key_list_rejects_malformed_and_duplicate_records(self):
        row = dict(account_index=INDEX, api_key_index=100, public_key="0x" + "1" * 80)
        for changes in (dict(api_key_index="100"), dict(public_key="0"), dict(account_index=INDEX + 1)):
            with self.subTest(changes=changes), self.assertRaises(SystemExit):
                o.free_slot(dict(code=200, api_keys=[{**row, **changes}]), INDEX)
        with self.assertRaises(SystemExit):
            o.free_slot(dict(code=200, api_keys=[row, row]), INDEX)
        self.assertEqual(o.free_slot(dict(code=200, api_keys=[row]), INDEX), 101)

    def test_slot_occupied_during_confirmation(self):
        occupied = dict(account_index=INDEX, api_key_index=100, public_key="0x" + "1" * 80)
        with (
            patch("lighter.SignerClient", return_value=self.client),
            patch("lighter.create_api_key", return_value=("fixture", "public", None)),
            patch.object(o, "wallet", return_value=("fixture", INDEX)),
            patch.object(
                o,
                "available_keys",
                side_effect=[dict(code=200, api_keys=[]), dict(code=200, api_keys=[occupied])],
            ),
            self.assertRaises(SystemExit),
        ):
            asyncio.run(o.register())
        self.client.change_api_key.assert_not_called()
        self.assertFalse(o.ENV.exists())

    def test_no_registration_when_preauthorization_fails(self):
        self.pre.side_effect = SystemExit("restrictions not confirmed")
        with (
            patch("lighter.SignerClient", return_value=self.client),
            patch("lighter.create_api_key", return_value=("fixture", "public", None)),
            patch.object(o, "wallet", return_value=("fixture", INDEX)),
            patch.object(o, "available_keys", return_value=dict(code=200, api_keys=[])),
            self.assertRaisesRegex(SystemExit, "restrictions not confirmed"),
        ):
            asyncio.run(o.register())
        self.client.change_api_key.assert_not_called()

    def test_missing_approval_stops_before_creating_a_key(self):
        with (
            patch.object(o, "wallet", return_value=("fixture", INDEX)),
            patch.object(o, "available_keys", return_value=dict(code=200, api_keys=[])),
            patch.object(o, "account", return_value={}),
            patch("lighter.create_api_key") as create,
            self.assertRaisesRegex(SystemExit, "approve"),
        ):
            asyncio.run(o.register())
        create.assert_not_called()
        self.client.change_api_key.assert_not_called()

    def test_owner_approval_requires_explicit_credentials(self):
        with self.assertRaisesRegex(SystemExit, "approve"):
            asyncio.run(o.main(["--approve"]))
        self.client.sign_approve_integrator.assert_not_called()

    def test_registration_resumes_only_with_confirmation_and_same_pair(self):
        self.client.change_api_key.side_effect = [(None, "lost response"), (Mock(code=200), None)]
        with (
            patch("lighter.SignerClient", return_value=self.client),
            patch("lighter.create_api_key", return_value=("fixture", "public", None)) as create,
            patch.object(o, "wallet", return_value=("fixture", INDEX)),
            patch.object(o, "available_keys", return_value=dict(code=200, api_keys=[])),
        ):
            with self.assertRaises(SystemExit):
                asyncio.run(o.register())
            pair = o.credentials(o.ENV)
            self.confirm.return_value = ""
            with self.assertRaises(SystemExit):
                asyncio.run(o.register(pair))
            self.client.change_api_key.assert_awaited_once()
            self.confirm.return_value = str(INDEX)
            self.assertEqual(asyncio.run(o.register(pair))[0], pair)
            create.assert_called_once()
            self.assertEqual(self.pre.call_count, 2)
            self.checked.assert_called_once()
            self.assertEqual(
                [x.kwargs["new_pubkey"] for x in self.client.change_api_key.await_args_list],
                ["public", "public"],
            )

    def test_duplicate_and_relative_settings(self):
        from history import state_root

        with self.assertRaises(ValueError):
            state_root("relative")
        with self.assertRaises(ValueError):
            o.credentials("relative.env")
        o.save_pair(INDEX, 100, "fixture", "public")
        with o.ENV.open("a") as out:
            out.write("LIGHTER_ACCOUNT_INDEX=123\n")
        with self.assertRaises(ValueError):
            o.credentials(o.ENV)

    def test_fee_display_and_attribution(self):
        self.change(limits("plus"))
        self.assertIn(
            f"maker {(40 + TEST_FEE) / 100:g}, taker {(100 + TEST_FEE) / 100:g}", self.output.getvalue()
        )
        self.assertEqual((o.INTEGRATOR, o.INTEGRATOR_FEE), (TEST_ID, TEST_FEE))

    def test_status_advanced_cannot_change_tier(self):
        sdk = Mock()
        sdk.SignerClient.return_value = self.client
        self.api.return_value = limits("advanced")
        with (
            patch.dict(sys.modules, {"lighter": sdk}),
            patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
        ):
            asyncio.run(o.main(["--status"]))
        self.assertEqual([x.args[0] for x in self.api.call_args_list], [GET])
        self.confirm.assert_not_called()
        self.assertIn("Ready.", self.output.getvalue())
        self.assertTrue(self.permissions.call_args.kwargs["readonly"])

    def test_missing_env(self):
        with (
            patch.object(o, "saved", return_value=None),
            patch.object(o.owner_wallet, "sign", side_effect=AssertionError),
        ):
            with self.assertRaises(SystemExit):
                asyncio.run(o.main(["--status"]))
        self.api.assert_not_called()


if __name__ == "__main__":
    unittest.main()

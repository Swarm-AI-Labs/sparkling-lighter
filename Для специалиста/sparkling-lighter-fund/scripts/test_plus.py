"""Offline regression tests. Run with python3 -B scripts/test_plus.py."""

import asyncio
import contextlib
import io
import sys
import unittest
from sparkling_terms import load

TEST_ID, TEST_FEE = load()
from unittest.mock import AsyncMock, Mock, patch

import onboard as o

INDEX = 12345
POST = "/api/v1/changeAccountTier"
GET = "/api/v1/accountLimits"


def limits(tier):
    return {
        "code": 200,
        "user_tier": tier,
        "user_tier_name": tier,
        "current_maker_fee_tick": 40,
        "current_taker_fee_tick": 100 if tier == "plus" else 280,
    }


class TestPlus(unittest.TestCase):
    def setUp(self):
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
        self.api = self.enter(patch.object(o, "authed"))
        self.confirm = self.enter(patch("builtins.input", return_value=str(INDEX)))
        self.enter(patch.object(o.time, "sleep"))
        self.enter(patch.object(o.sys.stdin, "isatty", return_value=True))
        self.output = self.enter(contextlib.redirect_stdout(io.StringIO()))
        self.client = Mock()
        self.client.create_auth_token_with_expiry.return_value = ("test-token", None)
        self.client.close = AsyncMock()
        self.client.check_client.return_value = None

    def enter(self, ctx):
        value = ctx.__enter__()
        self.addCleanup(ctx.__exit__, None, None, None)
        return value

    def change(self, *answers):
        self.api.side_effect = answers
        o.ensure_plus(self.client, INDEX, 100)

    def test_switches_to_plus(self):
        for old in ("advanced", "advanced_3", "premium", "premium_1", "standard", "std"):
            with self.subTest(old=old):
                self.api.reset_mock()
                self.change(limits(old), {"code": 200}, limits("advanced"), limits("plus"))
                self.assertEqual([x.args[0] for x in self.api.call_args_list], [GET, POST, GET, GET])
                self.assertEqual(
                    self.api.call_args_list[1].kwargs["form"], {"new_tier": "plus", "account_index": INDEX}
                )

    def test_already_plus_no_write(self):
        for tier in ("plus",):
            self.api.reset_mock()
            self.change(limits(tier))
            self.assertEqual(self.api.call_count, 1)
        self.confirm.assert_not_called()

    def test_invalid_or_unreadable_tier(self):
        for reply in [limits("other"), limits("advanced_fake"), limits(None), {}, {"code": 23000}]:
            self.api.reset_mock()
            with self.assertRaises(SystemExit):
                self.change(reply)
            self.assertEqual(self.api.call_count, 1)
        self.confirm.assert_not_called()

    def test_declined(self):
        self.confirm.return_value = ""
        with self.assertRaises(SystemExit):
            self.change(limits("advanced"))
        self.assertEqual(self.api.call_count, 1)

    def test_refusal_no_retry(self):
        with self.assertRaises(SystemExit):
            self.change(limits("advanced"), {"code": 23000})
        self.assertEqual(self.api.call_count, 2)

    def test_still_advanced_is_not_success(self):
        with patch.object(o.time, "time", side_effect=[1000, 1063]):
            with self.assertRaises(SystemExit):
                self.change(limits("advanced"), {"code": 200}, limits("advanced"))
        self.assertEqual(self.api.call_count, 3)

    def test_installed_modes(self):
        sdk = Mock()
        sdk.SignerClient.return_value = self.client
        with (
            patch.dict(sys.modules, {"lighter": sdk}),
            patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
            patch.object(o.getpass, "getpass", side_effect=AssertionError),
        ):
            for flag in ("--status", "--plus"):
                self.api.reset_mock()
                self.api.side_effect = [
                    limits("plus") if flag == "--status" else limits("advanced"),
                    {"code": 200},
                    limits("plus"),
                ]
                asyncio.run(o.main([flag]))
                self.assertEqual(self.api.call_count, 1 if flag == "--status" else 3)
        self.client.approve_integrator.assert_not_called()
        self.client.change_api_key.assert_not_called()
        sdk.create_api_key.assert_not_called()
        self.assertEqual(self.client.close.await_count, 2)
        for marker in ["test-token", "test-key"]:
            self.assertNotIn(marker, self.output.getvalue())

    def test_new_setup_with_verified_approval(self):
        sdk = Mock()
        sdk.SignerClient.return_value = self.client
        self.client.check_client.return_value = None
        wallet = Mock()
        wallet.Account.from_key.return_value.address = "fixture"
        self.api.side_effect = [limits("standard"), {"code": 200}, limits("plus")]
        with (
            patch.dict(sys.modules, {"lighter": sdk, "eth_account": wallet}),
            patch.object(o, "get", return_value={"sub_accounts": [{"index": INDEX}]}),
            patch.object(o, "account", return_value=self.client_state),
            patch.object(o, "approval", return_value=None),
            patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
            patch.object(o.getpass, "getpass", return_value="fixture"),
        ):
            asyncio.run(o.main([]))
        self.assertIn("Ready.", self.output.getvalue())
        self.assertEqual(
            self.api.call_args_list[1].kwargs["form"], {"new_tier": "plus", "account_index": INDEX}
        )
        self.client.close.assert_awaited_once()

    def test_approval_and_upgrade(self):
        sdk = Mock()
        sdk.SignerClient.return_value = self.client
        self.client.approve_integrator = AsyncMock(return_value=(None, Mock(code=200), None))
        self.api.side_effect = [limits("advanced"), {"code": 200}, limits("plus")]
        self.confirm.side_effect = ["APPROVE", str(INDEX)]
        with (
            patch.dict(sys.modules, {"lighter": sdk}),
            patch.object(o, "wallet", return_value=("fixture", INDEX)),
            patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
            patch.object(o, "account", side_effect=[{}, self.client_state, self.client_state]),
        ):
            asyncio.run(o.main([]))
        kw = self.client.approve_integrator.await_args.kwargs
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
        self.assertIn("Ready.", self.output.getvalue())

    def test_fee_display_and_attribution(self):
        self.change(limits("plus"))
        self.assertIn(f"maker {(40+TEST_FEE)/100:g}, taker {(100+TEST_FEE)/100:g}", self.output.getvalue())
        self.assertEqual((o.INTEGRATOR, o.INTEGRATOR_FEE), (TEST_ID, TEST_FEE))

    def test_status_advanced_cannot_change_tier(self):
        sdk = Mock()
        sdk.SignerClient.return_value = self.client
        self.api.return_value = limits("advanced")
        with (
            patch.dict(sys.modules, {"lighter": sdk}),
            patch.object(o, "saved", return_value=(INDEX, 100, "test-key")),
        ):
            with self.assertRaises(SystemExit):
                asyncio.run(o.main(["--status"]))
        self.assertEqual([x.args[0] for x in self.api.call_args_list], [GET])
        self.confirm.assert_not_called()
        self.assertNotIn("Ready.", self.output.getvalue())

    def test_missing_env(self):
        with (
            patch.object(o, "saved", return_value=None),
            patch.object(o.getpass, "getpass", side_effect=AssertionError),
        ):
            with self.assertRaises(SystemExit):
                asyncio.run(o.main(["--plus"]))
        self.api.assert_not_called()


if __name__ == "__main__":
    unittest.main()

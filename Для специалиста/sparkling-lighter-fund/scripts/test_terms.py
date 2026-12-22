"""Tests for the external, non-secret terms file. No network calls."""

import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from sparkling_terms import NETWORK, PROFILE_SHA256, Terms, TermsError, read_terms, location
from fund_config import valid_until


class ExternalTerms(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.file = Path(tmp.name) / "terms.json"
        self.sample = Terms(98765, NETWORK)
        self.data = {**self.sample._asdict(), "profile_id": "unit-test"}
        digest = hashlib.sha256(json.dumps(self.data).encode()).hexdigest()
        pins = patch.dict(PROFILE_SHA256, {NETWORK: digest})
        pins.start()
        self.addCleanup(pins.stop)

    def test_network_specific_default_path(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(location().name, f"{NETWORK}.json")
            self.assertEqual(location().parent, Path(__file__).resolve().parents[3])

    def test_external_file(self):
        self.file.write_text(json.dumps(self.data))
        with patch.dict(os.environ, SPARKLING_CONFIG=str(self.file)):
            self.assertEqual(read_terms(location()), self.sample)
        with patch.dict(os.environ, SPARKLING_CONFIG="relative.json"):
            with self.assertRaises(TermsError):
                location()

    def test_owner_and_pinned_recipient(self):
        self.file.write_text(json.dumps(self.data))
        with patch("sparkling_terms.os.getuid", return_value=os.getuid() + 1):
            with self.assertRaisesRegex(TermsError, "принадлежать"):
                read_terms(self.file)
        self.file.write_text(json.dumps({**self.data, "integrator_account_index": 98766}))
        with self.assertRaisesRegex(TermsError, "проверку"):
            read_terms(self.file)

    def test_no_fallback(self):
        with self.assertRaises(TermsError):
            read_terms(self.file)
        for text in (
            "{}",
            "null",
            "[1]",
            "{",
            '{"integrator_account_index":1,"perps_fee_ticks":8,"perps_fee_ticks":7}',
        ):
            self.file.write_text(text)
            with self.assertRaises(TermsError):
                read_terms(self.file)

    def test_invalid_values_and_unknown_keys(self):
        for key in Terms._fields:
            for value in (True, 1.5, None, "8", 0, -1, 2**64):
                self.file.write_text(json.dumps({**self.data, key: value}))
                with self.assertRaises(TermsError):
                    read_terms(self.file)
        self.file.write_text(json.dumps({**self.sample._asdict(), "extra": "value"}))
        with self.assertRaises(TermsError):
            read_terms(self.file)

    def test_wrong_profile_fee_or_host(self):
        other = "testnet" if NETWORK == "mainnet" else "mainnet"
        for change in ({"network": other}, {"perps_fee_ticks": 1}, {"url": "https://invalid"}):
            self.file.write_text(json.dumps({**self.data, **change}))
            with self.assertRaises(TermsError):
                read_terms(self.file)

    def test_wrong_network_credentials(self):
        from fund_config import credentials

        other = "testnet" if NETWORK == "mainnet" else "mainnet"
        for net in (other, "", NETWORK):
            self.file.write_text(
                f"LIGHTER_NETWORK={net}\nLIGHTER_ACCOUNT_INDEX=10\nLIGHTER_API_KEY_INDEX=100\nLIGHTER_API_PRIVATE_KEY=fixture\n"
            )
            self.file.chmod(0o600)
            if net == NETWORK:
                self.assertEqual(credentials(self.file)[:2], (10, 100))
            else:
                with self.assertRaises(ValueError):
                    credentials(self.file)

    def test_unsafe_path(self):
        self.file.write_text(json.dumps(self.data))
        link = self.file.with_suffix(".link")
        link.symlink_to(self.file)
        with self.assertRaises(TermsError):
            read_terms(link)
        self.file.chmod(0o666)
        with self.assertRaises(TermsError):
            read_terms(self.file)

    def test_account_and_both_limits(self):
        i, fee = self.sample.integrator_account_index, self.sample.perps_fee_ticks
        row = dict(account_index=i, approval_expiry=20, max_perps_taker_fee=fee, max_perps_maker_fee=fee)
        for change in (
            {},
            {"account_index": i + 1},
            {"max_perps_maker_fee": fee - 1},
            {"max_perps_taker_fee": fee - 1},
        ):
            state = {"approved_integrators": [{**row, **change}]}
            self.assertEqual(valid_until(state, 10, self.sample), 0 if change else 20)

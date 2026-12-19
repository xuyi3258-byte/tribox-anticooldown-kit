"""Unit tests for examples/instabox_adapter.py (no network, fake opener)."""

import io
import json
import os
import sys
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "examples"))

from instabox_adapter import (  # noqa: E402
    InstaBoxAdapter,
    PlatformUnknownError,
    machine_ids_from_env,
)


class FakeResponse:
    def __init__(self, status, payload):
        self.status = status
        self._body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def make_adapter(responses, **kwargs):
    calls = []

    def opener(request, timeout=None):
        calls.append(request)
        item = responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    adapter = InstaBoxAdapter(
        api_base="https://api.invalid",
        api_key="test-key-not-real",
        opener=opener,
        sleep=lambda _s: None,
        **kwargs,
    )
    return adapter, calls


class AdapterTests(unittest.TestCase):
    def test_get_state_running(self):
        adapter, calls = make_adapter([FakeResponse(200, {"status": "running"})])
        self.assertEqual(adapter.get_state("machine-a"), "running")
        self.assertEqual(calls[0].get_header("X-api-key"), "test-key-not-real")

    def test_get_state_aliases_and_wrapper(self):
        adapter, _ = make_adapter([FakeResponse(200, {"machine": {"state": "paused"}})])
        self.assertEqual(adapter.get_state("machine-a"), "suspended")

    def test_unknown_status_raises_fail_closed(self):
        adapter, _ = make_adapter([FakeResponse(200, {"status": "frobnicate"})])
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")

    def test_malformed_json_raises(self):
        adapter, _ = make_adapter([FakeResponse(200, b"not json")])
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")

    def test_409_not_retried(self):
        err = urllib.error.HTTPError("u", 409, "conflict", {}, io.BytesIO(b"{}"))
        adapter, calls = make_adapter([err])
        with self.assertRaises(PlatformUnknownError):
            adapter.resume("machine-a")
        self.assertEqual(len(calls), 1)

    def test_5xx_retried_then_success_same_idempotency_key(self):
        adapter, calls = make_adapter(
            [FakeResponse(503, {}), FakeResponse(200, {})]
        )
        adapter.resume("machine-a")
        self.assertEqual(len(calls), 2)
        keys = [c.get_header("Idempotency-key") for c in calls]
        self.assertTrue(keys[0])
        self.assertEqual(keys[0], keys[1])

    def test_retries_capped_at_three(self):
        adapter, calls = make_adapter(
            [FakeResponse(503, {})] * 5, max_attempts=99
        )
        with self.assertRaises(PlatformUnknownError):
            adapter.get_state("machine-a")
        self.assertEqual(len(calls), 3)

    def test_env_required_and_placeholder_rejected(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(PlatformUnknownError):
                InstaBoxAdapter()
        with mock.patch.dict(
            os.environ,
            {"INSTABOX_API_BASE": "https://api.example.com",
             "INSTABOX_API_KEY": "k"},
            clear=True,
        ):
            with self.assertRaises(PlatformUnknownError):
                InstaBoxAdapter()

    def test_machine_ids_from_env(self):
        with mock.patch.dict(
            os.environ, {"INSTABOX_MACHINE_IDS": "machine-a, machine-b"}, clear=True
        ):
            self.assertEqual(machine_ids_from_env(), ["machine-a", "machine-b"])
        with mock.patch.dict(
            os.environ, {"INSTABOX_MACHINE_IDS": "only-one"}, clear=True
        ):
            with self.assertRaises(PlatformUnknownError):
                machine_ids_from_env()


if __name__ == "__main__":
    unittest.main()

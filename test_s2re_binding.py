"""Sanitized checks for the S2 rebind patch. No live config, credentials, or logs."""
import importlib.util
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

PATCH = Path(__file__).with_name("p0-s2re-binding.patch")
# Explicit paths to copies: base already has the reviewed Desktop bind fix.
# No Docker calls, credentials, environment discovery, or load invocation.
BASE_DIR = os.environ.get("S2RE_REVIEW_BASE_DIR")
PATCHED_DIR = os.environ.get("S2RE_REVIEW_PATCHED_DIR")
OLD_SHA = "50c1161a1de792558b82577b7520551d72c91d63"
NEW_SHA = "a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf"
REPLACEMENTS = (
    ("ve-p0v2-20261212-", "ve-p0v-s2re-20261212-"),
    ("ve-p0v-20261212", "ve-p0v-s2re-20261212"),
    ("ve-p0v2-", "ve-p0vs2re-"),
    ("voucher_p0v2", "voucher_p0vs2re"),
    ('VHOST = "p0v2"', 'VHOST = "p0vs2re"'),
    ("127.0.0.1:18091", "127.0.0.1:18111"),
    ("listen on 18091", "listen on 18111"),
    ("127.0.0.1:25683", "127.0.0.1:25723"),
    (OLD_SHA, NEW_SHA),
    ("p0-50c1161.jar", "p0-a3f5c490.jar"),
)
REFUSED_HOSTS = (
    "ve-p0v2-app",
    "ve-p0v2-mysql",
    "ve-p0v2-redis",
    "ve-p0v2-mq",
    "finservice-mysql84",
    "127.0.0.1",
    "mysql",
    "",
)
KEPT_THRESHOLDS = (
    "PROTECTED_SHARED",
    "protected_mysql_id",
    "DRAIN_CAP = 600",
    "batch-size=250",
    "prefetch=500",
    "rate-limit.enabled=false",
    "concurrency=4",
)


def apply_bindings(text: str) -> str:
    for old, new in REPLACEMENTS:
        text = text.replace(old, new)
    return text


def parse_files(text: str) -> dict[str, list[str]]:
    files: dict[str, list[str]] = {}
    current = None
    for line in text.splitlines():
        if line.startswith("--- a/"):
            current = line[6:]
            files[current] = []
        elif current is not None:
            files[current].append(line)
    return files


class BindingPatchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = PATCH.read_text(encoding="utf-8")
        cls.files = parse_files(cls.text)

    def test_only_two_reviewed_files(self):
        self.assertEqual(set(self.files), {"p0v_harness.py", "load_ids.py"})

    def test_added_lines_are_exact_rebinding(self):
        for name, lines in self.files.items():
            removed, added = [], []

            def flush():
                self.assertEqual(len(removed), len(added), name)
                for old, new in zip(removed, added):
                    self.assertEqual(apply_bindings(old), new, old)
                removed.clear()
                added.clear()

            for line in lines:
                if line.startswith("@@") or line.startswith("+++"):
                    flush()
                elif line.startswith("-"):
                    if added:
                        flush()
                    removed.append(line[1:])
                elif line.startswith("+"):
                    added.append(line[1:])
                else:
                    flush()
            flush()

    def test_new_side_drops_old_stack_and_old_sha(self):
        added = "\n".join(ln[1:] for ln in self.text.splitlines() if ln.startswith("+"))
        for banned in ("ve-p0v2-", "voucher_p0v2", "50c1161", "18091", "25683", "password="):
            self.assertNotIn(banned, added)
        for required in (
            "ve-p0v-s2re-20261212",
            "ve-p0vs2re-app",
            "voucher_p0vs2re",
            'VHOST = "p0vs2re"',
            "127.0.0.1:18111",
            "127.0.0.1:25723",
            NEW_SHA,
            "p0-a3f5c490.jar",
        ):
            self.assertIn(required, added)

    def test_thresholds_and_fin_guard_are_not_deleted(self):
        removed = "\n".join(ln[1:] for ln in self.text.splitlines() if ln.startswith("-"))
        for kept in KEPT_THRESHOLDS:
            self.assertNotIn(kept, removed)
        self.assertIn("PROTECTED_SHARED = (\"ve-mysql\", \"ve-redis\", \"ve-mq\")", self.text)

    def test_load_guard_refuses_old_stack_and_fin(self):
        added = [
            ln[1:] for ln in self.files["load_ids.py"]
            if ln.startswith("+") and "host !=" in ln
        ]
        removed = [
            ln[1:] for ln in self.files["load_ids.py"]
            if ln.startswith("-") and "host !=" in ln
        ]
        self.assertEqual(removed, ['    if host != "ve-p0v2-app" or port != 8081:'])
        self.assertEqual(added, ['    if host != "ve-p0vs2re-app" or port != 8081:'])


    def test_actual_patched_modules_and_identity(self):
        self.assertTrue(BASE_DIR and PATCHED_DIR,
                        "Set S2RE_REVIEW_BASE_DIR and S2RE_REVIEW_PATCHED_DIR to reviewed base and patched copies")
        base, target = Path(BASE_DIR), Path(PATCHED_DIR)
        self.assertNotEqual(base.resolve(), target.resolve())
        modules = {}
        for name in ("p0v_harness.py", "load_ids.py"):
            original = (base / name).read_text(encoding="utf-8")
            actual = (target / name).read_text(encoding="utf-8")
            self.assertEqual(actual, apply_bindings(original), name)
            # Import only the exact compared copy; __main__ is not invoked.
            spec = importlib.util.spec_from_file_location("s2re_review_" + name[:-3], target / name)
            self.assertIsNotNone(spec)
            mod = importlib.util.module_from_spec(spec)
            sys.modules[spec.name] = mod
            spec.loader.exec_module(mod)
            modules[name] = mod
        h = modules["p0v_harness.py"]
        driver = modules["load_ids.py"]

        self.assertEqual(h.RUN_ID, "ve-p0v-s2re-20261212")
        self.assertEqual(h.P0_SHA, NEW_SHA)
        self.assertEqual(h.DB, "voucher_p0vs2re")
        self.assertEqual(h.VHOST, "p0vs2re")
        self.assertEqual(h.ISOLATED_NETWORK, "ve-p0vs2re-net")
        self.assertEqual(h.HTTP, "http://127.0.0.1:18111")
        self.assertEqual(h.MQ_API, "http://127.0.0.1:25723/api")
        self.assertEqual(h.DRAIN_CAP, 600)
        self.assertEqual(h.PROTECTED_SHARED, ("ve-mysql", "ve-redis", "ve-mq"))
        names = {f"ve-p0vs2re-{role}" for role in ("mysql", "redis", "mq", "probe", "app")}
        self.assertEqual(set(h.ALLOWED), names)
        self.assertEqual(set(h.REQUIRED_INFRA), names - {"ve-p0vs2re-app"})
        vols = {f"ve-p0v-s2re-20261212-{role}" for role in ("mysql", "redis", "mq")}
        self.assertEqual(set(h.ALLOWED_VOLUMES), vols)
        for vol in vols:
            self.assertTrue(h.volume_name_looks_isolated(vol))
        for vol in ("ve-p0v2-20261212-mysql", "ve-p0v2-20261212-redis", "ve-p0v2-20261212-mq"):
            self.assertFalse(h.volume_name_looks_isolated(vol))

        argv = ["load_ids.py", "1", "1"]
        for host in REFUSED_HOSTS:
            with self.subTest(host=host), self.assertRaises(SystemExit) as raised:
                driver.parse_config(argv, {"TARGET_HOST": host, "TARGET_PORT": "8081"})
            self.assertEqual(raised.exception.code, 2)
        with self.assertRaises(SystemExit) as raised:
            driver.parse_config(argv, {"TARGET_HOST": "ve-p0vs2re-app", "TARGET_PORT": "8080"})
        self.assertEqual(raised.exception.code, 2)
        cfg = driver.parse_config(argv, {"TARGET_HOST": "ve-p0vs2re-app", "TARGET_PORT": "8081"})
        self.assertEqual((cfg["host"], cfg["port"]), ("ve-p0vs2re-app", 8081))

        # Synthetic identity only. Real IDs must be independently supplied at S0.
        identity = {
            "protected_mysql_id": "a" * 64,
            "network_id": "b" * 64,
            "containers": {
                name: {"id": format(i, "064x"), "image_id": "sha256:" + "c" * 64,
                       "volumes": [] if name.endswith("-probe") else
                       ["ve-p0v-s2re-20261212-" + name.rsplit("-", 1)[-1]]}
                for i, name in enumerate(h.REQUIRED_INFRA, 1)
            },
        }
        def load_identity(value):
            with patch.dict(os.environ, {"P0V_EXPECTED_STACK_IDENTITY_JSON": json.dumps(value),
                                         "P0V_EXPECTED_STACK_IDENTITY_FILE": ""}, clear=True):
                return h.load_expected_stack_identity(required=True)
        self.assertEqual(load_identity(identity), identity)
        old_identity = dict(identity, containers={
            name.replace("ve-p0vs2re-", "ve-p0v2-"): entry
            for name, entry in identity["containers"].items()
        })
        with self.assertRaises(SystemExit) as raised:
            load_identity(old_identity)
        self.assertEqual(raised.exception.code, h.EXIT_REFUSED)

        with tempfile.TemporaryDirectory() as td, patch.object(h, "RUN", Path(td).resolve()):
            probe = "ve-p0vs2re-probe"
            info = {"NetworkSettings": {"Networks": {h.ISOLATED_NETWORK: {"NetworkID": identity["network_id"]}}},
                    "Mounts": [{"Type": "bind", "Source": str(h.RUN), "Destination": "/work"}]}
            h.verify_container_network_and_mounts(probe, info, identity)
            old_net = dict(info, NetworkSettings={"Networks": {"ve-p0v2-net": {"NetworkID": identity["network_id"]}}})
            with self.assertRaises(SystemExit):
                h.verify_container_network_and_mounts(probe, old_net, identity)
            child = h.RUN / "child"
            child.mkdir()
            wrong_work = dict(info, Mounts=[{"Type": "bind", "Source": str(child), "Destination": "/work"}])
            with self.assertRaises(SystemExit):
                h.verify_container_network_and_mounts(probe, wrong_work, identity)


if __name__ == "__main__":
    unittest.main()

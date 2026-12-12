"""Sanitized checks for the S2 rebind patch. No live config, credentials, or logs."""
import unittest
from pathlib import Path

PATCH = Path(__file__).with_name("p0-s2re-binding.patch")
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

        def allowed(host: str, port: int) -> bool:
            return host == "ve-p0vs2re-app" and port == 8081

        for host in REFUSED_HOSTS:
            self.assertFalse(allowed(host, 8081), host)
        self.assertFalse(allowed("ve-p0vs2re-app", 8080))
        self.assertTrue(allowed("ve-p0vs2re-app", 8081))


if __name__ == "__main__":
    unittest.main()

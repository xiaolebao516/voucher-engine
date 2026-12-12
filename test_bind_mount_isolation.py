#!/usr/bin/env python3
"""Targeted positive & negative tests for Docker Desktop bind-mount isolation in p0v_harness.py."""
from __future__ import annotations

import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path


def load_harness(path: Path):
    spec = importlib.util.spec_from_file_location("p0v_harness_under_test", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


HARNESS_PATH = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("p0v_harness.py")
H = load_harness(HARNESS_PATH)

WIN_RUN = r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212"
WSL_RUN = "/mnt/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212"
LINUX_RUN = "/opt/voucher-engine-p0-verify/runs/p0-verify-20261212"


class BindMountIsolationTests(unittest.TestCase):
    def test_positive_same_dedicated_run_dir(self) -> None:
        cases = [
            # EE317 actual S0 bind source (Windows Python + Docker Desktop WSL2)
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212/init.sql", WIN_RUN, False),
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212/jars/p0-50c1161.jar", WIN_RUN, False),
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212", WIN_RUN, True),
            # Windows NTFS case-insensitive equivalence
            ("/run/desktop/mnt/host/D/WYL/voucher-engine-p0-verify/runs/p0-verify-20261212/init.sql", WIN_RUN, False),
            # WSL Python + Docker Desktop WSL2
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212/init.sql", WSL_RUN, False),
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212", WSL_RUN, True),
            # Direct Windows / pure POSIX
            (r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212\init.sql", WIN_RUN, False),
            (r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212", WIN_RUN, True),
            ("/opt/voucher-engine-p0-verify/runs/p0-verify-20261212/init.sql", LINUX_RUN, False),
            ("/opt/voucher-engine-p0-verify/runs/p0-verify-20261212", LINUX_RUN, True),
        ]
        for msrc, run_p, exact in cases:
            with self.subTest(msrc=msrc, run_p=run_p, exact=exact):
                self.assertTrue(H.is_bind_source_allowed(msrc, run_p, exact=exact))

    def test_negative_traversal_bypass_and_other_resources(self) -> None:
        cases = [
            # Path traversal (.. / .)
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212/../p0-verify-20261211/init.sql", WIN_RUN, False),
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212/sub/../../p0-verify-20261212/init.sql", WIN_RUN, False),
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212/./init.sql", WIN_RUN, False),
            (r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212\..\other\init.sql", WIN_RUN, False),
            # Sibling prefix trick & non-current run dirs
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212-evil/init.sql", WIN_RUN, False),
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261211/init.sql", WIN_RUN, False),
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/ve-p0v-20261212/init.sql", WIN_RUN, False),
            # Parent dir outside RUN
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/init.sql", WIN_RUN, False),
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/init.sql", WIN_RUN, False),
            # Wrong drive / unrelated Fin repo / Docker socket / host root
            ("/run/desktop/mnt/host/c/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212/init.sql", WIN_RUN, False),
            ("/run/desktop/mnt/host/d/wyl/finservice-agent/data/init.sql", WIN_RUN, False),
            ("/var/run/docker.sock", WIN_RUN, False),
            ("/etc/passwd", WIN_RUN, False),
            ("/var/run/docker.sock", LINUX_RUN, False),
            # Probe /work must be exact RUN, not subdir or file
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212/init.sql", WIN_RUN, True),
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212/sub", WIN_RUN, True),
            # Backslash smuggling inside Docker Desktop POSIX path
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212\\..\\other", WIN_RUN, False),
            # UNC / relative / empty / NUL / drive root
            (r"\\server\share\init.sql", WIN_RUN, False),
            ("//server/share/init.sql", WIN_RUN, False),
            ("init.sql", WIN_RUN, False),
            ("", WIN_RUN, False),
            ("/run/desktop/mnt/host/d/wyl/voucher-engine-p0-verify/runs/p0-verify-20261212/init.sql\x00", WIN_RUN, False),
            ("/run/desktop/mnt/host/d/init.sql", r"D:\\", False),
            # Cross-scheme & pure Linux case-sensitivity
            ("/run/desktop/mnt/host/d/opt/voucher-engine-p0-verify/runs/p0-verify-20261212/init.sql", LINUX_RUN, False),
            ("/opt/voucher-engine-p0-verify/runs/P0-VERIFY-20261212/init.sql", LINUX_RUN, False),
        ]
        for msrc, run_p, exact in cases:
            with self.subTest(msrc=msrc, run_p=run_p, exact=exact):
                self.assertFalse(H.is_bind_source_allowed(msrc, run_p, exact=exact))

    def test_negative_symlink_escape_inside_run_dir(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td).resolve()
            run_dir = base / "runs" / "p0-verify-20261212"
            outside_dir = base / "outside"
            run_dir.mkdir(parents=True)
            outside_dir.mkdir(parents=True)
            secret = outside_dir / "secret.sql"
            secret.write_text("-- outside", encoding="utf-8")
            good = run_dir / "init.sql"
            good.write_text("-- inside", encoding="utf-8")
            escape = run_dir / "escape.sql"
            escape.symlink_to(secret)

            self.assertTrue(H.is_bind_source_allowed(str(good), str(run_dir), exact=False))
            self.assertFalse(H.is_bind_source_allowed(str(escape), str(run_dir), exact=False))


if __name__ == "__main__":
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(BindMountIsolationTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)

#!/usr/bin/env python3
"""Offline synthetic tests for host bind-path equivalence and isolation."""
from __future__ import annotations

import importlib.util
import os
import sys
import tempfile
import unittest
from pathlib import Path


def load_harness(path: Path):
    spec = importlib.util.spec_from_file_location("p0v_harness_under_test", path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


HARNESS_PATH = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("p0v_harness.py")
H = load_harness(HARNESS_PATH)


class BindMountIsolationTests(unittest.TestCase):
    def test_windows_mapping(self):
        root = r"D:\synthetic\run"
        self.assertEqual(H._host_bind_path(root, windows=True), root)
        self.assertEqual(H._host_bind_path("/run/desktop/mnt/host/d/synthetic/run", windows=True), root)
        self.assertEqual(H._host_bind_path("/run/desktop/mnt/host/D/synthetic/run/init.sql", windows=True),
                         root + r"\init.sql")

    def test_invalid_or_unverified_paths(self):
        for p in ("", "relative", "//host/share", r"\\host\share", "D:relative",
                  "/mnt/d/synthetic/run", "/run/desktop/mnt/host/d/synthetic/../run",
                  "/run/desktop/mnt/host/d/synthetic/./run", r"D:\synthetic\..\run",
                  "/run/desktop/mnt/host/d/synthetic/run\x00",
                  r"/run/desktop/mnt/host/d/synthetic\run"):
            with self.subTest(path=p):
                self.assertIsNone(H._host_bind_path(p, windows=True))
        self.assertIsNone(H._host_bind_path("/run/desktop/mnt/host/d/synthetic/run", windows=False))
        self.assertIsNone(H._host_bind_path(r"D:\synthetic\run", windows=False))

    def test_actual_containment(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td).resolve()
            root = base / "run"
            sibling = base / "run-other"
            root.mkdir()
            sibling.mkdir()
            inside = root / "init.sql"
            outside = sibling / "init.sql"
            inside.write_text("-- synthetic", encoding="utf-8")
            outside.write_text("-- synthetic", encoding="utf-8")
            self.assertTrue(H.is_bind_source_allowed(str(inside), str(root)))
            self.assertTrue(H.is_bind_source_allowed(str(root), str(root), exact=True))
            self.assertFalse(H.is_bind_source_allowed(str(inside), str(root), exact=True))
            self.assertFalse(H.is_bind_source_allowed(str(outside), str(root)))
            self.assertFalse(H.is_bind_source_allowed(str(root / "missing.sql"), str(root)))
            self.assertFalse(H.is_bind_source_allowed(str(inside), str(base / "missing")))
            self.assertFalse(H.is_bind_source_allowed(str(base), str(root)))
            self.assertFalse(H.is_bind_source_allowed(str(inside), str(Path(root.anchor))))
            if os.name != "nt":
                other_case = base / "RUN"
                other_case.mkdir()
                self.assertFalse(H.is_bind_source_allowed(str(other_case), str(root)))

    def test_symlink_containment(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td).resolve()
            root = base / "run"
            outside = base / "outside"
            root.mkdir()
            outside.mkdir()
            (outside / "init.sql").write_text("-- synthetic", encoding="utf-8")
            link = root / "link"
            try:
                link.symlink_to(outside, target_is_directory=True)
            except (OSError, NotImplementedError) as exc:
                self.skipTest(f"symlink unavailable: {exc}")
            self.assertFalse(H.is_bind_source_allowed(str(link / "init.sql"), str(root)))
            self.assertFalse(H.is_bind_source_allowed(str(link / "missing.sql"), str(root)))

    @unittest.skipUnless(os.name == "nt", "requires a real Windows host filesystem")
    def test_windows_alias_resolves_actual_file(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            file = root / "init.sql"
            file.write_text("-- synthetic", encoding="utf-8")
            def alias(p):
                return "/run/desktop/mnt/host/" + p.drive[0].lower() + "/" + "/".join(p.parts[1:])
            self.assertTrue(H.is_bind_source_allowed(alias(file), str(root)))
            self.assertTrue(H.is_bind_source_allowed(alias(root), str(root), exact=True))
            self.assertFalse(H.is_bind_source_allowed(alias(root / "missing.sql"), str(root)))


if __name__ == "__main__":
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(BindMountIsolationTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)

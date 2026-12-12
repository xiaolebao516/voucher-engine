"""Offline regression for the S6a Windows command-line input fix.

No Docker, no live scene, and no stub module. Requires S6A_STDIN_BASE_DIR to
contain the actual pinned p0v_harness.py and p0v_fault_harness.py. The patch
must apply to that harness, and the fault harness bytes must stay identical.
"""
import hashlib
import importlib.util
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PATCH = Path(__file__).with_name("p0-fault2-s6a-stdin.patch")
BASE_HARNESS_SHA256 = "d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac"
BASE_FAULT_SHA256 = "a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c"
PATCHED_HARNESS_SHA256 = "9e006b692ca31d7078ac39052f93403f0d0877cff1b221763240450473e9e46a"
STATEMENT_SHA256 = "ff679fa58f0079381d2898dd88e0ea82297654c96592cf554c3315c4b6a0b26f"
WINDOWS_COMMAND_LIMIT = 32767
SHELL = (
    'sql=$(cat && printf x) || exit $?; sql=${sql%x}; '
    'exec mysql -u"$1" -p"$2" -N -D "$3" -e "$sql"'
)


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def require_base() -> Path:
    raw = os.environ.get("S6A_STDIN_BASE_DIR", "").strip()
    if not raw:
        raise AssertionError(
            "S6A_STDIN_BASE_DIR must point at the actual pinned harness directory "
            "(stub fallback is disabled)"
        )
    base = Path(raw)
    harness = base / "p0v_harness.py"
    fault = base / "p0v_fault_harness.py"
    if not harness.is_file() or not fault.is_file():
        raise AssertionError(f"missing pinned modules in {base}")
    if sha256(harness) != BASE_HARNESS_SHA256 or sha256(fault) != BASE_FAULT_SHA256:
        raise AssertionError("pinned harness hashes do not match the held-scene files")
    return base


def s6a_first_chunk() -> str:
    orders = 10_000
    chunk = 1000
    seed_ids = list(range(600_001, 600_001 + orders))
    values = []
    for idx in range(0, chunk):
        oid = seed_ids[idx]
        uid = 700_001 + idx
        bucket = idx % 16
        values.append(
            f"({oid}, {uid}, 1, 0, {bucket}, DATE_SUB(NOW(), INTERVAL 1200 SECOND))"
        )
    return (
        "INSERT INTO tb_voucher_order (id, user_id, voucher_id, status, stock_bucket_id, create_time) VALUES "
        + ", ".join(values)
    )


def apply_patch(base: Path) -> Path:
    dest = Path(tempfile.mkdtemp(prefix="s6a-stdin-"))
    shutil.copyfile(base / "p0v_harness.py", dest / "p0v_harness.py")
    shutil.copyfile(base / "p0v_fault_harness.py", dest / "p0v_fault_harness.py")
    proc = subprocess.run(
        ["git", "apply", "--check", str(PATCH)],
        cwd=dest,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise AssertionError(proc.stderr[-400:])
    subprocess.run(["git", "apply", str(PATCH)], cwd=dest, check=True)
    return dest


def load_harness(dest: Path):
    spec = importlib.util.spec_from_file_location("s6a_stdin_harness_under_test", dest / "p0v_harness.py")
    if spec is None or spec.loader is None:
        raise AssertionError("could not load the patched harness")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _unix_dir(shell: str, path: Path) -> str:
    proc = subprocess.run(
        [shell, "-c", 'cd "$1" && pwd', "sh", str(path)],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _run_guard(shell: str, env: dict, unix_bin: str, stdin: bytes) -> subprocess.CompletedProcess:
    script = 'export PATH="$4:$PATH"; ' + SHELL
    return subprocess.run(
        [shell, "-c", script, "sh", "user", "pw", "voucher_p0vfault2", unix_bin],
        input=stdin,
        capture_output=True,
        env=env,
    )


def find_sh() -> str:
    for candidate in ("sh", r"C:\Program Files\Git\bin\sh.exe"):
        try:
            proc = subprocess.run([candidate, "-c", "exit 0"], capture_output=True)
        except OSError:
            continue
        if proc.returncode == 0:
            return candidate
    raise AssertionError("a local sh is required to prove exact byte delivery")


class PatchHygieneTest(unittest.TestCase):
    def test_patch_touches_only_input_delivery(self):
        text = PATCH.read_text(encoding="utf-8")
        files = [line[6:] for line in text.splitlines() if line.startswith("--- a/")]
        self.assertEqual(files, ["p0v_harness.py"])
        added = "\n".join(
            line[1:] for line in text.splitlines()
            if line.startswith("+") and not line.startswith("+++")
        )
        removed = "\n".join(
            line[1:] for line in text.splitlines()
            if line.startswith("-") and not line.startswith("---")
        )
        self.assertIn("input_text", added)
        self.assertIn('"-i"', added)
        self.assertIn(SHELL, added)
        self.assertNotIn("cat;", added)
        self.assertIn('"-e", statement', removed)
        for forbidden in ("GRANT", "FLUSHDB", "docker kill", "SIGKILL", "appendonly", "S6_BATCH_ORDERS", "chunk = 1000"):
            self.assertNotIn(forbidden, added)
            self.assertNotIn(forbidden, removed)
        self.assertNotIn("tb_voucher_order", added)

    def test_base_dir_is_mandatory(self):
        saved = os.environ.pop("S6A_STDIN_BASE_DIR", None)
        try:
            with self.assertRaises(AssertionError):
                require_base()
        finally:
            if saved is not None:
                os.environ["S6A_STDIN_BASE_DIR"] = saved


class ActualModuleTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.base = require_base()
        cls.dest = apply_patch(cls.base)
        cls.module = load_harness(cls.dest)

    def test_hashes_and_acceptance_text_stay_fixed(self):
        self.assertEqual(sha256(self.dest / "p0v_harness.py"), PATCHED_HARNESS_SHA256)
        self.assertEqual(sha256(self.dest / "p0v_fault_harness.py"), BASE_FAULT_SHA256)
        self.assertEqual(sha256(self.base / "p0v_fault_harness.py"), sha256(self.dest / "p0v_fault_harness.py"))
        fault = (self.dest / "p0v_fault_harness.py").read_text(encoding="utf-8")
        harness = (self.dest / "p0v_harness.py").read_text(encoding="utf-8")
        for required in (
            "S6_BATCH_ORDERS = 10_000",
            "chunk = 1000",
            "INSERT INTO tb_voucher_order (id, user_id, voucher_id, status, stock_bucket_id, create_time) VALUES ",
            "DATE_SUB(NOW(), INTERVAL 1200 SECOND)",
            "timed_out == S6_BATCH_ORDERS and sent_cnt == S6_BATCH_ORDERS and pend_cnt == 0",
            "def run_s6a_timeout_batch(",
        ):
            self.assertIn(required, fault)
        for required in (
            "START TRANSACTION;",
            "DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=1;",
            "def sql_int(statement: str) -> int:",
            "def redis(*args: str) -> str:",
            'return dexec("ve-p0vfault2-redis", ["redis-cli", *args]).stdout.strip()',
        ):
            self.assertIn(required, harness)
        self.assertNotIn(SHELL, fault)

    def test_s6a_statement_moves_to_stdin_without_changing_bytes(self):
        statement = s6a_first_chunk()
        self.assertEqual(hashlib.sha256(statement.encode()).hexdigest(), STATEMENT_SHA256)
        self.assertEqual(statement.count("DATE_SUB(NOW(), INTERVAL 1200 SECOND)"), 1000)
        self.assertTrue(statement.startswith(
            "INSERT INTO tb_voucher_order (id, user_id, voucher_id, status, stock_bucket_id, create_time) VALUES "
            "(600001, 700001, 1, 0, 0, DATE_SUB(NOW(), INTERVAL 1200 SECOND))"
        ))
        self.assertTrue(statement.endswith(
            "(601000, 701000, 1, 0, 7, DATE_SUB(NOW(), INTERVAL 1200 SECOND))"
        ))
        calls = self._install_success()
        self.module.sql(statement)
        self.assertEqual(len(calls), 1)
        recorded = calls[0]
        self.assertEqual(recorded["input_text"], statement)
        self.assertEqual(recorded["timeout"], 180)
        self.assertFalse(recorded["check"])
        command = subprocess.list2cmdline(recorded["cmd"])
        old = subprocess.list2cmdline([
            "docker", "exec", "ve-p0vfault2-mysql", "mysql",
            "-uuser", "-ppw", "-N", "-D", "voucher_p0vfault2", "-e", statement,
        ])
        self.assertGreater(len(old), WINDOWS_COMMAND_LIMIT)
        self.assertLess(len(command), WINDOWS_COMMAND_LIMIT)
        self.assertNotIn(statement, command)
        self.assertEqual(
            recorded["cmd"][:6],
            ["docker", "exec", "-i", "ve-p0vfault2-mysql", "sh", "-c"],
        )
        self.assertEqual(recorded["cmd"][6], SHELL)
        self.assertEqual(recorded["cmd"][7:], ["sh", "user", "pw", self.module.DB])
        self.assertFalse((self.dest / "SCENE_HOLD").exists())

    def test_short_query_failure_and_sentinel_branches(self):
        calls = self._install_success()
        self.assertEqual(self.module.sql("SELECT 1"), "ok")
        self.assertEqual(calls[0]["input_text"], "SELECT 1")
        self.assertEqual(calls[0]["cmd"][:4], ["docker", "exec", "-i", "ve-p0vfault2-mysql"])

        self.module.PROBE["on"] = True
        self.module.PROBE["n"] = 0
        self.module.sql("SELECT 1")
        self.assertEqual(self.module.PROBE["n"], 1)
        self.module.PROBE["on"] = False

        def fail_run(cmd, cwd=None, timeout=120, check=True, env=None, input_text=None):
            class Proc:
                returncode = 1
                stdout = ""
                stderr = "mysql-failed"
            return Proc()

        self.module.run = fail_run
        with self.assertRaises(RuntimeError) as raised:
            self.module.sql("SELECT 1")
        self.assertIn("docker exec ve-p0vfault2-mysql", str(raised.exception))
        self.assertFalse((self.dest / "SCENE_HOLD").exists())

        seen = []

        def sentinel_run(cmd, cwd=None, timeout=120, check=True, env=None, input_text=None):
            seen.append(input_text)
            class Proc:
                returncode = 0
                stdout = "other-run\n"
                stderr = ""
            return Proc()

        self.module.SCENE_MUTATED = False
        self.module.run = sentinel_run
        with self.assertRaises(SystemExit) as leave:
            self.module.sql("INSERT INTO tb_voucher_order VALUES (1)", mutate=True)
        self.assertEqual(leave.exception.code, self.module.EXIT_REFUSED)
        self.assertEqual(seen, [
            "SELECT run_id FROM p0v_sentinel WHERE id=1",
            "SELECT DATABASE()",
        ])
        self.assertNotIn("INSERT INTO tb_voucher_order VALUES (1)", seen)
        self.assertFalse((self.dest / "SCENE_HOLD").exists())

    def test_redis_and_other_execs_do_not_gain_stdin(self):
        calls = self._install_success(stdout="1\n")
        self.assertEqual(self.module.redis("GET", "seckill:stock:1"), "1")
        self.assertEqual(calls[0]["cmd"], [
            "docker", "exec", "ve-p0vfault2-redis", "redis-cli", "GET", "seckill:stock:1",
        ])
        self.assertIsNone(calls[0]["input_text"])

    def test_shell_delivers_exact_statement_bytes(self):
        # Local sh only. This is not Windows text-mode, Docker, or MySQL execution.
        shell = find_sh()
        samples = [
            s6a_first_chunk(),
            "SELECT 1",
            "SELECT 1\n",
            "ends-with-x",
            "START TRANSACTION;DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=1;COMMIT;",
            "line1\nline2\n",
        ]
        script = 'sql=$(cat && printf x) || exit $?; sql=${sql%x}; printf %s "$sql"'
        self.assertIn(script.split("; printf")[0], SHELL)
        for sample in samples:
            proc = subprocess.run(
                [shell, "-c", script],
                input=sample.encode(),
                capture_output=True,
                check=True,
            )
            self.assertEqual(proc.stdout, sample.encode(), len(sample))

    def test_failed_read_exits_before_mysql(self):
        # Local sh stand-ins only. A failing cat must not reach exec mysql.
        shell = find_sh()
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            bindir = root / "bin"
            bindir.mkdir()
            marker = root / "mysql-invoked"
            (bindir / "cat").write_bytes(b"#!/bin/sh\nprintf 'partial-bytes\\n'\nexit 41\n")
            (bindir / "mysql").write_bytes(b"#!/bin/sh\nprintf invoked >\"$MYSQL_MARKER\"\nexit 0\n")
            subprocess.run(
                [shell, "-c", 'chmod +x "$1"/cat "$1"/mysql', "sh", str(bindir)],
                check=True,
            )
            unix_bin = _unix_dir(shell, bindir)
            env = os.environ.copy()
            env["MYSQL_MARKER"] = _unix_dir(shell, root) + "/mysql-invoked"
            # Git's sh prepends /usr/bin, so the stand-ins are placed first inside the shell.
            failed = _run_guard(shell, env, unix_bin, b"should-not-be-used")
            self.assertEqual(failed.returncode, 41)
            self.assertFalse(marker.exists())
            self.assertNotIn(b"invoked", failed.stdout)
            self.assertNotIn(b"partial-bytes", failed.stdout)

            (bindir / "cat").write_bytes(b"#!/bin/sh\nexit 1\n")
            empty = _run_guard(shell, env, unix_bin, b"")
            self.assertEqual(empty.returncode, 1)
            self.assertFalse(marker.exists())

            okdir = root / "ok"
            okdir.mkdir()
            (okdir / "mysql").write_bytes(
                b"#!/bin/sh\n"
                b"while [ $# -gt 0 ]; do\n"
                b"  if [ \"$1\" = \"-e\" ]; then printf %s \"$2\" >\"$MYSQL_MARKER\"; exit 0; fi\n"
                b"  shift\n"
                b"done\n"
                b"exit 2\n"
            )
            subprocess.run([shell, "-c", 'chmod +x "$1"/mysql', "sh", str(okdir)], check=True)
            ok_bin = _unix_dir(shell, okdir)
            for sample in (
                b"SELECT 1",
                b"SELECT 1\n",
                b"ends-with-x",
                s6a_first_chunk().encode(),
            ):
                if marker.exists():
                    marker.unlink()
                passed = _run_guard(shell, env, ok_bin, sample)
                self.assertEqual(passed.returncode, 0, sample[:24])
                self.assertEqual(
                    hashlib.sha256(marker.read_bytes()).hexdigest(),
                    hashlib.sha256(sample).hexdigest(),
                )

    def _install_success(self, stdout="ok\n"):
        calls = []

        def fake_run(cmd, cwd=None, timeout=120, check=True, env=None, input_text=None):
            calls.append({
                "cmd": cmd,
                "timeout": timeout,
                "check": check,
                "input_text": input_text,
            })
            class Proc:
                returncode = 0
                stderr = ""
            if input_text == "SELECT run_id FROM p0v_sentinel WHERE id=1":
                Proc.stdout = self.module.RUN_ID + "\n"
            elif input_text == "SELECT DATABASE()":
                Proc.stdout = self.module.DB + "\n"
            else:
                Proc.stdout = stdout
            return Proc()

        self.module.run = fake_run
        self.module.assert_world = lambda require_app=False: None
        self.module.env_required = lambda name: {"P0V_MYSQL_USER": "user", "P0V_MYSQL_PASSWORD": "pw"}[name]
        self.module.SCENE_MUTATED = False
        return calls


if __name__ == "__main__":
    unittest.main()

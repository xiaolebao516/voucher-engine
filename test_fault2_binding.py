"""Sanitized offline checks for the fresh S4-S6 fault2 target rebind patch and compose template.

No live config, credentials, Docker calls, environment discovery, or load runs.
Requires FAULT2_REVIEW_BASE_DIR and FAULT2_REVIEW_PATCHED_DIR for mandatory actual-module checks.
"""
import importlib.util
import json
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

PATCH = Path(__file__).with_name("p0-fault2-binding.patch")
COMPOSE_TEMPLATE = Path(__file__).with_name("compose.fault2.template.yml")
# Required explicit paths to reviewed base copies (p0v_harness.py with f3acf48d
# Desktop bind fix applied, p0v_fault_harness.py @ 3e63eb59, load_ids.py @ 84b9e99e)
# and the patched copies after applying p0-fault2-binding.patch (+ p0-fault-s4a-seed-wait.patch
# on p0v_fault_harness.py).
BASE_DIR = os.environ.get("FAULT2_REVIEW_BASE_DIR")
PATCHED_DIR = os.environ.get("FAULT2_REVIEW_PATCHED_DIR")
SEED_PATCH = os.environ.get("FAULT2_REVIEW_SEED_PATCH")

OLD_SHA = "50c1161a1de792558b82577b7520551d72c91d63"
NEW_SHA = "a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf"

REPLACEMENTS = (
    ("ve-p0v2-20261212-", "ve-p0v-fault2-20261212-"),
    ("ve-p0v-20261212", "ve-p0v-fault2-20261212"),
    ("ve-p0v2-", "ve-p0vfault2-"),
    ("voucher_p0v2", "voucher_p0vfault2"),
    ('VHOST = "p0v2"', 'VHOST = "p0vfault2"'),
    ("127.0.0.1:18091", "127.0.0.1:18131"),
    ("listen on 18091", "listen on 18131"),
    ("127.0.0.1:25683", "127.0.0.1:25743"),
    (OLD_SHA, NEW_SHA),
    ("p0-50c1161.jar", "p0-a3f5c490.jar"),
)

REFUSED_HOSTS = (
    "ve-p0v2-app",
    "ve-p0v2-mysql",
    "ve-p0v2-redis",
    "ve-p0v2-mq",
    "ve-p0vs2re-app",
    "ve-p0vs2re-mysql",
    "ve-p0vs2re-redis",
    "ve-p0vs2re-mq",
    "ve-p0vfault-app",
    "ve-p0vfault-mysql",
    "ve-p0vfault-redis",
    "ve-p0vfault-mq",
    "finservice-mysql84",
    "127.0.0.1",
    "mysql",
    "",
)

KEPT_GUARDS = (
    "PROTECTED_SHARED",
    "protected_mysql_id",
    "DRAIN_CAP = 600",
    "batch-size=250",
    "prefetch=500",
    "rate-limit.enabled=false",
    "concurrency=4",
    '["docker", "stop", app_cid]',
    '["docker", "start", app_cid]',
    '["docker", "stop", redis_cid]',
    "P0V_EXPECTED_FAULT_HARNESS_SHA256",
    "normal_restart_backlog_recovery",
)

BANNED_OLD_TOKENS = (
    "ve-p0v2-",
    "ve-p0v-20261212",
    "voucher_p0v2",
    "ve-p0vs2re-",
    "ve-p0v-s2re-20261212",
    "voucher_p0vs2re",
    "ve-p0vfault-",
    "ve-p0v-fault-20261212",
    'voucher_p0vfault"',
    "voucher_p0vfault'",
    "voucher_p0vfault?",
    'VHOST = "p0vfault"',
    "50c1161",
    "18091",
    "18111",
    "18121",
    "25683",
    "25723",
    "25733",
    "password=",
    "docker kill",
    "SIGKILL",
)


def apply_bindings(text: str) -> str:
    for old, new in REPLACEMENTS:
        text = text.replace(old, new)
    return text


def apply_reviewed_seed_patch(source: str, patch_text: str) -> str:
    """Apply the pinned seed patch in memory with exact line counts and context."""
    lines = patch_text.splitlines()
    if lines[:2] != ["--- a/p0v_fault_harness.py", "+++ b/p0v_fault_harness.py"]:
        raise AssertionError("unexpected seed patch file")
    result = source.splitlines(keepends=False)
    offset = 0
    i = 2
    hunks = 0
    while i < len(lines):
        header = re.fullmatch(r"@@ -(\d+),(\d+) \+(\d+),(\d+) @@", lines[i])
        if header is None:
            raise AssertionError("invalid seed patch header")
        old_start, old_count, new_start, new_count = map(int, header.groups())
        i += 1
        old, new = [], []
        while i < len(lines) and not lines[i].startswith("@@"):
            line = lines[i]
            if not line or line[0] not in " +-":
                raise AssertionError("invalid seed patch line")
            if line[0] in " -":
                old.append(line[1:])
            if line[0] in " +":
                new.append(line[1:])
            i += 1
        pos = old_start - 1 + offset
        if (len(old) != old_count or len(new) != new_count
                or new_start != old_start + offset or result[pos:pos + old_count] != old):
            raise AssertionError("seed patch context mismatch")
        result[pos:pos + old_count] = new
        offset += new_count - old_count
        hunks += 1
    if hunks != 3:
        raise AssertionError("expected three reviewed seed hunks")
    return "\n".join(result) + ("\n" if source.endswith("\n") else "")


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


class Fault2BindingPatchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = PATCH.read_text(encoding="utf-8")
        cls.files = parse_files(cls.text)

    def test_only_three_reviewed_files(self):
        self.assertEqual(
            set(self.files),
            {"p0v_fault_harness.py", "p0v_harness.py", "load_ids.py"},
        )

    def test_added_lines_are_exact_rebinding(self):
        for name, lines in self.files.items():
            removed, added = [], []

            def flush():
                self.assertEqual(len(removed), len(added), name)
                for old, new in zip(removed, added):
                    self.assertEqual(apply_bindings(old), new, f"{name}: {old}")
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

    def test_new_side_drops_all_prior_stacks(self):
        added = "\n".join(
            ln[1:] for ln in self.text.splitlines()
            if ln.startswith("+") and not ln.startswith("+++")
        )
        for banned in BANNED_OLD_TOKENS:
            self.assertNotIn(banned, added)

        for required in (
            "ve-p0v-fault2-20261212",
            "ve-p0vfault2-app",
            "ve-p0vfault2-probe",
            "ve-p0vfault2-redis",
            "ve-p0vfault2-mysql",
            "ve-p0vfault2-mq",
            "ve-p0vfault2-net",
            "ve-p0v-fault2-20261212-mysql",
            "ve-p0v-fault2-20261212-redis",
            "ve-p0v-fault2-20261212-mq",
            "voucher_p0vfault2",
            'VHOST = "p0vfault2"',
            "127.0.0.1:18131",
            "127.0.0.1:25743",
            NEW_SHA,
            "p0-a3f5c490.jar",
        ):
            self.assertIn(required, added)

    def test_guards_thresholds_and_normal_stop_are_not_deleted(self):
        removed = "\n".join(
            ln[1:] for ln in self.text.splitlines()
            if ln.startswith("-") and not ln.startswith("---")
        )
        for kept in KEPT_GUARDS:
            self.assertNotIn(kept, removed)
        self.assertIn('PROTECTED_SHARED = ("ve-mysql", "ve-redis", "ve-mq")', self.text)
        self.assertIn('h.run(["docker", "stop", app_cid], timeout=60)', self.text)
        self.assertIn('h.run(["docker", "start", app_cid], timeout=60)', self.text)

    def test_load_guard_refuses_prior_stacks_and_fin(self):
        added = [
            ln[1:] for ln in self.files["load_ids.py"]
            if ln.startswith("+") and "host !=" in ln
        ]
        removed = [
            ln[1:] for ln in self.files["load_ids.py"]
            if ln.startswith("-") and "host !=" in ln
        ]
        self.assertEqual(removed, ['    if host != "ve-p0v2-app" or port != 8081:'])
        self.assertEqual(added, ['    if host != "ve-p0vfault2-app" or port != 8081:'])

    def test_compose_template_matches_fault2_and_has_no_secrets(self):
        yml = COMPOSE_TEMPLATE.read_text(encoding="utf-8")
        for required in (
            "name: ve-p0v-fault2-20261212",
            'p0v.run: "ve-p0v-fault2-20261212"',
            "container_name: ve-p0vfault2-mysql",
            "container_name: ve-p0vfault2-redis",
            "container_name: ve-p0vfault2-mq",
            "container_name: ve-p0vfault2-probe",
            "MYSQL_DATABASE: voucher_p0vfault2",
            "MYSQL_ROOT_PASSWORD: ${P0V_MYSQL_PASSWORD:?set P0V_MYSQL_PASSWORD}",
            "RABBITMQ_DEFAULT_VHOST: p0vfault2",
            '"127.0.0.1:25743:15672"',
            "name: ve-p0vfault2-net",
            "name: ve-p0v-fault2-20261212-mysql",
            "name: ve-p0v-fault2-20261212-redis",
            "name: ve-p0v-fault2-20261212-mq",
            "--innodb-flush-log-at-trx-commit=1",
            "--sync-binlog=1",
            "--innodb-buffer-pool-size=268435456",
            ".:/work",
            "${P0V_MYSQL_PASSWORD:?set P0V_MYSQL_PASSWORD}",
            "${P0V_RABBIT_USER:?set P0V_RABBIT_USER}",
            "${P0V_RABBIT_PASSWORD:?set P0V_RABBIT_PASSWORD}",
        ):
            self.assertIn(required, yml)
        for banned in (
            "ve-p0v2-",
            "ve-p0vs2re-",
            "ve-p0vfault-",
            "ve-p0v-fault-20261212",
            "finservice",
            "18091",
            "18111",
            "18121",
            "25683",
            "25723",
            "25733",
            ":3306",
            ":6379",
        ):
            self.assertNotIn(banned, yml)

        # This fixed template uses block-style YAML mappings. Check mapping
        # keys, not substrings of values such as ${P0V_MYSQL_PASSWORD:?set ...}.
        self.assertNotRegex(yml, r"""(?m)^[ \t]+(?:MYSQL_USER|MYSQL_PASSWORD|'MYSQL_USER'|'MYSQL_PASSWORD'|"MYSQL_USER"|"MYSQL_PASSWORD")[ \t]*:""")

        def service_environment(name):
            service = re.search(rf"(?ms)^  {re.escape(name)}:\n(.*?)(?=^  \S|^\S|\Z)", yml)
            self.assertIsNotNone(service, name)
            body = service.group(1)
            env = re.search(r"(?ms)^    environment:\n(.*?)(?=^    \S|\Z)", body)
            self.assertIsNotNone(env, name)
            # Require the reviewed block-mapping shape and exact values;
            # do not silently ignore malformed, duplicate or additional keys.
            entries = {}
            for line in env.group(1).splitlines():
                match = re.fullmatch(r"      ([A-Z][A-Z0-9_]*): (.+)", line)
                self.assertIsNotNone(match, f"{name}: unexpected environment mapping")
                key, value = match.groups()
                self.assertNotIn(key, entries, f"{name}: duplicate environment key")
                entries[key] = value
            return body, entries

        mysql, mysql_env = service_environment("mysql")
        self.assertEqual(mysql_env, {
            "TZ": "Asia/Shanghai",
            "MYSQL_DATABASE": "voucher_p0vfault2",
            "MYSQL_ROOT_PASSWORD": "${P0V_MYSQL_PASSWORD:?set P0V_MYSQL_PASSWORD}",
        })
        self.assertNotRegex(mysql, r"""(?m)^    (?:ports|'ports'|"ports")[ \t]*:""")
        redis, redis_env = service_environment("redis")
        self.assertEqual(redis_env, {"TZ": "Asia/Shanghai"})
        redis_cmds = re.findall(r"""(?m)^    (?:command|'command'|"command")[ \t]*:.*$""", redis)
        self.assertEqual(
            redis_cmds,
            ["    command: redis-server --appendonly yes --maxmemory 256mb --maxmemory-policy noeviction"],
        )
        self.assertNotRegex(redis, r"""(?m)^    (?:ports|'ports'|"ports")[ \t]*:""")
        _, mq_env = service_environment("rabbitmq")
        self.assertEqual(mq_env, {
            "TZ": "Asia/Shanghai",
            "RABBITMQ_DEFAULT_VHOST": "p0vfault2",
            "RABBITMQ_DEFAULT_USER": "${P0V_RABBIT_USER:?set P0V_RABBIT_USER}",
            "RABBITMQ_DEFAULT_PASS": "${P0V_RABBIT_PASSWORD:?set P0V_RABBIT_PASSWORD}",
        })

    def test_actual_patched_modules_and_identity(self):
        self.assertTrue(
            BASE_DIR and PATCHED_DIR,
            "Set FAULT2_REVIEW_BASE_DIR and FAULT2_REVIEW_PATCHED_DIR; actual module checks are mandatory",
        )
        base, target = Path(BASE_DIR), Path(PATCHED_DIR)
        self.assertNotEqual(base.resolve(), target.resolve())

        for name in ("p0v_harness.py", "load_ids.py"):
            original = (base / name).read_text(encoding="utf-8")
            actual = (target / name).read_text(encoding="utf-8")
            self.assertEqual(actual, apply_bindings(original), name)
            for stale in ("ve-p0v2-", "ve-p0vs2re-", "ve-p0vfault-"):
                self.assertNotIn(stale, actual, name)

        self.assertTrue(SEED_PATCH, "Set FAULT2_REVIEW_SEED_PATCH to the fixed 04fa36b seed patch")
        seed_text = Path(SEED_PATCH).read_text(encoding="utf-8")
        fault_expected = apply_reviewed_seed_patch(
            apply_bindings((base / "p0v_fault_harness.py").read_text(encoding="utf-8")), seed_text)
        fault_actual = (target / "p0v_fault_harness.py").read_text(encoding="utf-8")
        self.assertEqual(fault_actual, fault_expected, "complete fault harness after both reviewed patches")
        for stale in ("ve-p0v2-", "ve-p0vs2re-", "ve-p0vfault-", "ve-p0v-fault-20261212"):
            self.assertNotIn(stale, fault_actual, "p0v_fault_harness.py")
        self.assertIn("def wait_queue_seeded(", fault_actual)

        def load_mod(mod_name: str, path: Path):
            spec = importlib.util.spec_from_file_location(mod_name, path)
            self.assertIsNotNone(spec)
            mod = importlib.util.module_from_spec(spec)
            sys.modules[mod_name] = mod
            spec.loader.exec_module(mod)
            return mod

        h = load_mod("p0v_harness", target / "p0v_harness.py")
        driver = load_mod("fault2_review_load_ids", target / "load_ids.py")
        fh = load_mod("fault2_review_p0v_fault_harness", target / "p0v_fault_harness.py")

        self.assertEqual(h.RUN_ID, "ve-p0v-fault2-20261212")
        self.assertEqual(h.P0_SHA, NEW_SHA)
        self.assertEqual(h.DB, "voucher_p0vfault2")
        self.assertEqual(h.VHOST, "p0vfault2")
        self.assertEqual(h.ISOLATED_NETWORK, "ve-p0vfault2-net")
        self.assertEqual(h.HTTP, "http://127.0.0.1:18131")
        self.assertEqual(h.MQ_API, "http://127.0.0.1:25743/api")
        self.assertEqual(h.DRAIN_CAP, 600)
        self.assertEqual(h.PROTECTED_SHARED, ("ve-mysql", "ve-redis", "ve-mq"))

        names = {f"ve-p0vfault2-{role}" for role in ("mysql", "redis", "mq", "probe", "app")}
        self.assertEqual(set(h.ALLOWED), names)
        self.assertEqual(set(h.REQUIRED_INFRA), names - {"ve-p0vfault2-app"})
        vols = {f"ve-p0v-fault2-20261212-{role}" for role in ("mysql", "redis", "mq")}
        self.assertEqual(set(h.ALLOWED_VOLUMES), vols)
        for vol in vols:
            self.assertTrue(h.volume_name_looks_isolated(vol))
        for other_vol in (
            "ve-p0v2-20261212-mysql",
            "ve-p0v2-20261212-redis",
            "ve-p0v2-20261212-mq",
            "ve-p0v-s2re-20261212-mysql",
            "ve-p0v-s2re-20261212-redis",
            "ve-p0v-s2re-20261212-mq",
            "ve-p0v-fault-20261212-mysql",
            "ve-p0v-fault-20261212-redis",
            "ve-p0v-fault-20261212-mq",
        ):
            self.assertFalse(h.volume_name_looks_isolated(other_vol))

        self.assertEqual(
            set(fh.SCENARIOS),
            {
                "s4a-intrabatch",
                "s4b-crossbatch",
                "s5-restart",
                "s6a-timeout-batch",
                "s6b-refund-replay",
                "s6c-redis-outage",
            },
        )
        self.assertTrue(callable(fh.wait_queue_seeded))
        with patch.dict(os.environ, {"P0V_EXPECTED_FAULT_HARNESS_SHA256": "0" * 64}, clear=True):
            with self.assertRaises(SystemExit) as raised:
                fh.verify_fault_harness_hash()
            self.assertEqual(raised.exception.code, h.EXIT_REFUSED)

        argv = ["load_ids.py", "1", "1"]
        for host in REFUSED_HOSTS:
            with self.subTest(host=host), self.assertRaises(SystemExit) as raised:
                driver.parse_config(argv, {"TARGET_HOST": host, "TARGET_PORT": "8081"})
            self.assertEqual(raised.exception.code, 2)
        with self.assertRaises(SystemExit) as raised:
            driver.parse_config(argv, {"TARGET_HOST": "ve-p0vfault2-app", "TARGET_PORT": "8080"})
        self.assertEqual(raised.exception.code, 2)
        cfg = driver.parse_config(argv, {"TARGET_HOST": "ve-p0vfault2-app", "TARGET_PORT": "8081"})
        self.assertEqual((cfg["host"], cfg["port"]), ("ve-p0vfault2-app", 8081))

        identity = {
            "protected_mysql_id": "a" * 64,
            "network_id": "b" * 64,
            "containers": {
                name: {
                    "id": format(i, "064x"),
                    "image_id": "sha256:" + "c" * 64,
                    "volumes": [] if name.endswith("-probe") else [
                        "ve-p0v-fault2-20261212-" + name.rsplit("-", 1)[-1]
                    ],
                }
                for i, name in enumerate(h.REQUIRED_INFRA, 1)
            },
        }

        def load_identity(value):
            with patch.dict(
                os.environ,
                {
                    "P0V_EXPECTED_STACK_IDENTITY_JSON": json.dumps(value),
                    "P0V_EXPECTED_STACK_IDENTITY_FILE": "",
                },
                clear=True,
            ):
                return h.load_expected_stack_identity(required=True)

        self.assertEqual(load_identity(identity), identity)
        for stale_prefix in ("ve-p0v2-", "ve-p0vs2re-", "ve-p0vfault-"):
            stale_identity = dict(
                identity,
                containers={
                    name.replace("ve-p0vfault2-", stale_prefix): entry
                    for name, entry in identity["containers"].items()
                },
            )
            with self.subTest(stale_prefix=stale_prefix), self.assertRaises(SystemExit) as raised:
                load_identity(stale_identity)
            self.assertEqual(raised.exception.code, h.EXIT_REFUSED)

        with tempfile.TemporaryDirectory() as td, patch.object(h, "RUN", Path(td).resolve()):
            probe = "ve-p0vfault2-probe"
            info = {
                "NetworkSettings": {
                    "Networks": {h.ISOLATED_NETWORK: {"NetworkID": identity["network_id"]}}
                },
                "Mounts": [{"Type": "bind", "Source": str(h.RUN), "Destination": "/work"}],
            }
            h.verify_container_network_and_mounts(probe, info, identity)
            for wrong_net in ("ve-p0v2-net", "ve-p0vs2re-net", "ve-p0vfault-net"):
                bad = dict(
                    info,
                    NetworkSettings={"Networks": {wrong_net: {"NetworkID": identity["network_id"]}}},
                )
                with self.subTest(wrong_net=wrong_net), self.assertRaises(SystemExit):
                    h.verify_container_network_and_mounts(probe, bad, identity)
            child = h.RUN / "child"
            child.mkdir()
            wrong_work = dict(info, Mounts=[{"Type": "bind", "Source": str(child), "Destination": "/work"}])
            with self.assertRaises(SystemExit):
                h.verify_container_network_and_mounts(probe, wrong_work, identity)

            # Exercise the changed fault-module Redis identity lookup with
            # synthetic inspect data. All Docker I/O is mocked, no scenario runs.
            redis_name = "ve-p0vfault2-redis"
            redis_entry = identity["containers"][redis_name]
            redis_info = {
                "Id": redis_entry["id"],
                "Config": {"Labels": {"p0v.run": h.RUN_ID}},
                "State": {"Status": "running", "StartedAt": "synthetic-start"},
                "NetworkSettings": info["NetworkSettings"],
                "Mounts": [{"Type": "volume", "Name": redis_entry["volumes"][0],
                            "Destination": "/data"}],
            }
            with patch.dict(h.BOUND, {redis_name: redis_entry["id"]}, clear=True), \
                    patch.object(h, "EXPECTED_STACK_IDENTITY", identity), \
                    patch.object(h, "verify_container_image") as verify_image, \
                    patch.object(h, "docker_inspect", return_value=redis_info) as inspect:
                self.assertEqual(fh.verify_dedicated_redis_identity()["id"], redis_entry["id"])
                inspect.assert_called_once_with(redis_name)
                verify_image.assert_called_once_with(redis_name, redis_info)
                for wrong in (
                    dict(redis_info, Id="f" * 64),
                    dict(redis_info, Config={"Labels": {"p0v.run": "ve-p0v-20261212"}}),
                    dict(redis_info, Config={"Labels": {"p0v.run": "ve-p0v-fault-20261212"}}),
                    dict(redis_info, Mounts=[{"Type": "volume", "Name": "ve-p0v2-20261212-redis",
                                             "Destination": "/data"}]),
                    dict(redis_info, Mounts=[{"Type": "volume", "Name": "ve-p0v-fault-20261212-redis",
                                             "Destination": "/data"}]),
                    dict(redis_info, NetworkSettings={"Networks": {"ve-p0vs2re-net": {
                        "NetworkID": identity["network_id"]}}}),
                    dict(redis_info, NetworkSettings={"Networks": {"ve-p0vfault-net": {
                        "NetworkID": identity["network_id"]}}}),
                ):
                    inspect.return_value = wrong
                    with self.assertRaises(SystemExit) as raised:
                        fh.verify_dedicated_redis_identity()
                    self.assertEqual(raised.exception.code, h.EXIT_REFUSED)


if __name__ == "__main__":
    unittest.main()

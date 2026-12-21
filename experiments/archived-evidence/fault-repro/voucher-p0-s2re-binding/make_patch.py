import difflib
import hashlib
from pathlib import Path

ROOT = Path(r"D:\wyl\voucher-p0-s2re-binding")
SRC_HARNESS = Path(r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212\p0v_harness.py")
SRC_LOAD = Path(r"D:\wyl\voucher-engine-p0-verify\runs\p0-verify-20261212\load_ids.py")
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


def apply_bindings(text: str) -> str:
    for old, new in REPLACEMENTS:
        text = text.replace(old, new)
    return text


def logical(text: str) -> list[str]:
    return text.replace("\r\n", "\n").replace("\r", "\n").splitlines(keepends=True)


def main() -> None:
    ROOT.mkdir(parents=True, exist_ok=True)
    harness = SRC_HARNESS.read_text(encoding="utf-8")
    load = SRC_LOAD.read_text(encoding="utf-8")
    patched_harness = apply_bindings(harness)
    patched_load = apply_bindings(load)
    if "86dbf35e314dcd4e128261acd76de47263ad03f4" not in patched_harness:
        raise SystemExit("baseline SHA was dropped")
    leftovers = ["ve-p0v2", "voucher_p0v2", "50c1161", "18091", "25683", 'VHOST = "p0v2"']
    for name, text in (("harness", patched_harness), ("load", patched_load)):
        found = [item for item in leftovers if item in text]
        if found:
            raise SystemExit(f"{name} still contains {found}")
    for kept in ("PROTECTED_SHARED", "protected_mysql_id", "DRAIN_CAP = 600",
                 "batch-size=250", "prefetch=500", "rate-limit.enabled=false"):
        if kept not in patched_harness:
            raise SystemExit(f"threshold missing: {kept}")
    (ROOT / "p0v_harness.py").write_bytes(patched_harness.encode("utf-8"))
    (ROOT / "load_ids.py").write_bytes(patched_load.encode("utf-8"))
    parts = []
    for name, old, new in (
        ("p0v_harness.py", harness, patched_harness),
        ("load_ids.py", load, patched_load),
    ):
        parts.extend(difflib.unified_diff(
            logical(old), logical(new),
            fromfile=f"a/{name}", tofile=f"b/{name}",
        ))
    patch = "".join(parts)
    if not patch.endswith("\n"):
        patch += "\n"
    (ROOT / "p0-s2re-binding.patch").write_text(patch, encoding="utf-8", newline="\n")
    print("patch_bytes", len(patch.encode()))
    print("patch_sha256", hashlib.sha256(patch.encode()).hexdigest())
    print("harness_sha256", hashlib.sha256(patched_harness.encode("utf-8")).hexdigest())
    print("load_sha256", hashlib.sha256(patched_load.encode("utf-8")).hexdigest())


if __name__ == "__main__":
    main()

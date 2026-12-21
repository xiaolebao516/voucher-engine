import re
from pathlib import Path

src = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\logs")
dst = Path(r"D:\wyl\voucher-p0-report-fault2-20261212\evidence")
dst.mkdir(parents=True, exist_ok=True)
text_re = re.compile(r"[A-Za-z]:\\[^\s']+")
for path in sorted(src.glob("*.log")):
    raw = path.read_text(encoding="utf-8")
    clean = text_re.sub("<local-path>", raw)
    if "password" in clean.lower():
        raise SystemExit(f"secret marker in {path.name}")
    (dst / path.name).write_text(clean, encoding="utf-8", newline="\n")
    print(path.name, "changed" if raw != clean else "unchanged")

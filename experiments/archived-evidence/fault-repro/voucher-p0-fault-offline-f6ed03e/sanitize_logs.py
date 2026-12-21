import re
from pathlib import Path

src = Path(r"D:\wyl\voucher-p0-fault-offline-f6ed03e\logs")
out = Path(r"D:\wyl\voucher-p0-fault-offline-f6ed03e\sanitized")
out.mkdir(exist_ok=True)
for name in ("test_fault_binding.log", "test_bind_mount_isolation.log"):
    text = (src / name).read_text(encoding="utf-8", errors="replace")
    text = re.sub(r"[A-Za-z]:\\[^\s']+", "<local-path>", text)
    (out / name).write_text(text, encoding="utf-8", newline="\n")
    print(name, "drive_left", bool(re.search(r"[A-Za-z]:\\", text)), "password", "password=" in text.lower())

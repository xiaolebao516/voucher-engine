from pathlib import Path
text = Path(r"D:\wyl\voucher-engine-s2fix-a3f5c490\runs\p0-s2re-20261212\compose.yml").read_text(encoding="utf-8")
for line in text.splitlines():
    if "PASSWORD" in line or "PASS" in line or "USER" in line or "DATABASE" in line or "VHOST" in line:
        key = line.split(":", 1)[0].strip()
        value = line.split(":", 1)[1].strip() if ":" in line else ""
        print(key, "len", len(value), "hex", all(c in "0123456789abcdef" for c in value))

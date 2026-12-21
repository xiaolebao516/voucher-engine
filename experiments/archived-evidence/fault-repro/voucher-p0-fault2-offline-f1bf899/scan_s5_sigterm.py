from pathlib import Path
raw = Path(r"D:\wyl\voucher-p0-fault2-s5-archive-20261212\logs\ve-p0vfault2-app.log").read_bytes()
text = raw.decode("utf-8", "replace")
needles = ("SIGTERM", "sigterm", "ShutdownHook", "Received", "AMQP", "Consumer", "listener")
for line in text.splitlines():
    low = line.lower()
    if "password" in low or "authorization" in low:
        continue
    if any(needle.lower() in line for needle in needles):
        print(line[:240])

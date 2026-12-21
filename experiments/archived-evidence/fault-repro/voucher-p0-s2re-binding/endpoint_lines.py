import subprocess
proc = subprocess.run(["docker", "logs", "ve-p0vs2re-app"], capture_output=True)
text = (proc.stdout + proc.stderr).decode("utf-8", "replace")
needles = ("redisson", "rabbitmq", "amqp://", "Hikari", "mysql", "Started Voucher")
for ln in text.splitlines():
    low = ln.lower()
    if "password" in low:
        continue
    if any(n.lower() in low for n in needles):
        print(ln[:240])

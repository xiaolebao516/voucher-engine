import subprocess
proc = subprocess.run(["docker", "logs", "ve-p0vfault-app"], capture_output=True)
text = (proc.stdout + proc.stderr).decode("utf-8", "replace")
for banned in ("127.0.0.1:3307", "voucher_engine", "33306", "finservice", "ve-p0v2-", "ve-p0vs2re-"):
    print("log_has", banned, banned in text)
for ln in text.splitlines():
    low = ln.lower()
    if "password" in low:
        continue
    if any(s in low for s in ("redisson", "rabbitmq", "amqp://", "hikari", "started voucher")):
        print(ln[:220])

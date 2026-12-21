import subprocess
proc = subprocess.run(["docker", "logs", "ve-p0vs2re-app"], capture_output=True)
text = (proc.stdout + proc.stderr).decode("utf-8", "replace")
for ln in text.splitlines():
    low = ln.lower()
    if "password" in low or "token" in low:
        continue
    if "localhost" in low or "127.0.0.1" in low:
        print(ln[:240])

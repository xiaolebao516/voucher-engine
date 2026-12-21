import subprocess
from pathlib import Path

repo = r"D:\wyl\voucher-engine-p0-verify"
sha = "f9e30eba3da3b3474472fc544fe5ed1568498314"
dest = Path(r"D:\wyl\voucher-p0-fault2-offline-f1bf899\review")
for name in ("test_fault2_binding.py", "compose.fault2.template.yml", "init.fault2.sql"):
    data = subprocess.check_output(["git", "-C", repo, "show", f"{sha}:{name}"])
    (dest / name).write_bytes(data)
    print(name, len(data), data.startswith(b"\xef\xbb\xbf"))

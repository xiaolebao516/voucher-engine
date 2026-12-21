import importlib.util
import socket
from pathlib import Path

path = Path(r"D:\wyl\voucher-p0-s2re-binding\load_ids.py")
spec = importlib.util.spec_from_file_location("load_ids_s2re", path)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

original_socket = socket.socket


def fail_socket(*args, **kwargs):
    raise AssertionError("parse_config opened a socket")


socket.socket = fail_socket
hosts = (
    "ve-p0v2-app",
    "ve-p0v2-mysql",
    "finservice-mysql84",
    "127.0.0.1",
    "",
)
for host in hosts:
    try:
        mod.parse_config(["load_ids.py", "16", "1"], {"TARGET_HOST": host, "TARGET_PORT": "8081"})
        print("accepted", host)
    except SystemExit as exc:
        print("refused", host, exc.code)
try:
    mod.parse_config(["load_ids.py", "16", "1"], {"TARGET_HOST": "ve-p0vs2re-app", "TARGET_PORT": "8080"})
    print("accepted_wrong_port")
except SystemExit as exc:
    print("refused_wrong_port", exc.code)
cfg = mod.parse_config(
    ["load_ids.py", "16", "1"],
    {"TARGET_HOST": "ve-p0vs2re-app", "TARGET_PORT": "8081"},
)
print("accepted_new", cfg["host"], cfg["port"], "orders_sent", 0)
socket.socket = original_socket

import json
import subprocess

ids = {
    "mysql": "sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b",
    "redis": "sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe",
    "rabbit": "sha256:606d8c0d6b3c18d1da9afc53bc7cdb2a8d5486df91b5a9830e9e07626c9ae281",
    "temurin": "sha256:d5ba8a33c5ed157816c148ec3010926438430d197cd435324c9ef17fd86df75f",
    "python": "sha256:2f17fc044b579bab302c2e8054d3a686e2cb9a83de48e70534b94cd8ebbe06a9",
}
for name, image in ids.items():
    proc = subprocess.run(
        ["docker", "image", "inspect", image],
        text=True, capture_output=True,
    )
    print("IMAGE", name, proc.returncode)
    if proc.returncode != 0:
        continue
    info = json.loads(proc.stdout)[0]
    cfg = info.get("Config") or {}
    env = [e for e in (cfg.get("Env") or []) if e.startswith(("MYSQL_VERSION", "REDIS_VERSION", "RABBITMQ_VERSION", "JAVA_VERSION", "PYTHON_VERSION"))]
    labels = cfg.get("Labels") or {}
    keep = {k: labels[k] for k in labels if "version" in k.lower() or k in {"org.opencontainers.image.version"}}
    print("env", env)
    print("labels", keep)

"""下载并打包 rclone 命令行二进制（linux/amd64）。

输出：
  public/runtime/rclone
  public/runtime/manifest.json

只用 Python 标准库；重复运行会跳过已存在的同版本二进制。
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import urllib.request
import zipfile
from pathlib import Path

RCLONE_VERSION = "1.76.0"
ROOT = Path(__file__).resolve().parent.parent
CACHE = Path(os.environ.get("RCLONE_CACHE", ROOT / ".cache" / "rclone")).resolve()
OUT = ROOT / "public" / "runtime"
URL = f"https://downloads.rclone.org/v{RCLONE_VERSION}/rclone-v{RCLONE_VERSION}-linux-amd64.zip"


def log(message: str) -> None:
    print(f"[rclone-runtime] {message}", flush=True)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download() -> Path:
    CACHE.mkdir(parents=True, exist_ok=True)
    archive = CACHE / f"rclone-v{RCLONE_VERSION}-linux-amd64.zip"
    if archive.exists() and archive.stat().st_size > 10_000_000:
        return archive
    log(f"下载 {URL}")
    tmp = archive.with_suffix(".part")
    request = urllib.request.Request(URL, headers={"User-Agent": "rclone-runtime/1.0 (+dopame)"})
    with urllib.request.urlopen(request, timeout=180) as response, open(tmp, "wb") as out:
        shutil.copyfileobj(response, out)
    tmp.rename(archive)
    return archive


def ensure_binary(archive: Path) -> Path:
    OUT.mkdir(parents=True, exist_ok=True)
    target = OUT / "rclone"
    if target.exists():
        try:
            current = subprocess.run([str(target), "version"], capture_output=True, text=True, timeout=10).stdout
            if f"v{RCLONE_VERSION}" in current:
                log(f"已存在 rclone v{RCLONE_VERSION}，跳过")
                return target
        except Exception:
            pass
    log("解包 rclone")
    with zipfile.ZipFile(archive) as bundle:
        member = next(name for name in bundle.namelist() if name.endswith("/rclone") and name.count("/") == 1)
        with bundle.open(member) as src, open(target, "wb") as dst:
            shutil.copyfileobj(src, dst)
    target.chmod(0o755)
    return target


def main() -> int:
    if sys.platform != "linux" or os.uname().machine not in ("x86_64", "amd64"):
        raise SystemExit("必须在 Linux x86_64 上运行")

    archive = download()
    binary = ensure_binary(archive)
    version = subprocess.run([str(binary), "version"], capture_output=True, text=True, timeout=15).stdout.splitlines()[0]
    manifest = {
        "rcloneVersion": version,
        "binary": "rclone",
        "bytes": binary.stat().st_size,
        "sha256": sha256(binary),
        "archiveSha256": sha256(archive),
    }
    (OUT / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    log(f"完成：{binary}（{manifest['bytes'] / 1048576:.1f} MB，{version}）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

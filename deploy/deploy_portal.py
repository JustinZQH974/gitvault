import os
import time
from pathlib import Path
import paramiko

HOST = os.environ.get("GITVAULT_SSH_HOST", "")
USER = os.environ.get("GITVAULT_SSH_USER", "admin")
PASS = os.environ.get("GITVAULT_SSH_PASS", "")
LOCAL_BASE = Path(__file__).resolve().parent
REMOTE_BASE = "/opt/gitvault"


def ensure_remote_dir(sftp, remote_dir: str):
    parts = remote_dir.strip("/").split("/")
    cur = ""
    for p in parts:
        cur += "/" + p
        try:
            sftp.stat(cur)
        except IOError:
            sftp.mkdir(cur)


def upload_dir(sftp, local_dir: Path, remote_dir: str):
    ensure_remote_dir(sftp, remote_dir)
    for item in local_dir.iterdir():
        rpath = f"{remote_dir}/{item.name}"
        if item.is_dir():
            upload_dir(sftp, item, rpath)
        else:
            sftp.put(str(item), rpath)


def main():
    if not HOST or not PASS:
        raise RuntimeError("请先通过环境变量 GITVAULT_SSH_HOST / GITVAULT_SSH_USER / GITVAULT_SSH_PASS 指定目标服务器信息")

    c = paramiko.SSHClient()
    c.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    c.connect(HOST, username=USER, password=PASS, timeout=10)

    sftp = c.open_sftp()
    sftp.put(str(LOCAL_BASE / "docker-compose.yml"), f"{REMOTE_BASE}/docker-compose.yml")
    upload_dir(sftp, LOCAL_BASE / "portal", f"{REMOTE_BASE}/portal")
    sftp.close()

    print(f"Building and starting gitvault-portal on {HOST}...")
    stdin, stdout, stderr = c.exec_command("cd /opt/gitvault && docker compose up -d --build gitvault-portal")
    print(stdout.read().decode("utf-8", errors="replace"))
    print(stderr.read().decode("utf-8", errors="replace"))
    code = stdout.channel.recv_exit_status()
    if code != 0:
        raise RuntimeError(f"docker compose up failed with exit code {code}")

    for _ in range(20):
        _, out, _ = c.exec_command("curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:3088/api/overview")
        status = out.read().decode().strip()
        if status == "200":
            print("GitVault Portal HTTP 3088 is LIVE and healthy!")
            break
        time.sleep(1.5)
    else:
        _, logs, _ = c.exec_command("docker logs --tail 50 gitvault-portal")
        print("Portal logs:", logs.read().decode("utf-8", errors="replace"))
        raise RuntimeError("Portal failed readiness check")

    c.close()


if __name__ == "__main__":
    main()

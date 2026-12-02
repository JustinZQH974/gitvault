import os
import time
from pathlib import Path
import paramiko

HOST = os.environ.get("GITVAULT_SSH_HOST", "")
USER = os.environ.get("GITVAULT_SSH_USER", "admin")
PASS = os.environ.get("GITVAULT_SSH_PASS", "")
LOCAL_BASE = Path(__file__).resolve().parent


def run_ssh(client, cmd):
    stdin, stdout, stderr = client.exec_command(cmd)
    out = stdout.read().decode("utf-8", errors="replace")
    err = stderr.read().decode("utf-8", errors="replace")
    code = stdout.channel.recv_exit_status()
    return code, out, err


def main():
    if not HOST or not PASS:
        raise RuntimeError("请先通过环境变量 GITVAULT_SSH_HOST / GITVAULT_SSH_USER / GITVAULT_SSH_PASS 指定目标服务器信息")

    c = paramiko.SSHClient()
    c.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    c.connect(HOST, username=USER, password=PASS, timeout=10)

    sftp = c.open_sftp()
    sftp.put(
        str(LOCAL_BASE / "docker-compose.yml"),
        "/opt/gitvault/docker-compose.yml",
    )
    sftp.close()

    print("Starting gitvault-db and gitvault-gitea...")
    code, out, err = run_ssh(c, "cd /opt/gitvault && docker compose up -d gitvault-db gitvault-gitea")
    print(out, err)

    for _ in range(30):
        code, out, _ = run_ssh(c, "curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:3089/api/v1/version")
        if out.strip() == "200":
            print("Gitea HTTP API ready!")
            break
        time.sleep(2)
    else:
        raise RuntimeError("Gitea did not become ready in time")

    create_user_cmd = (
        f"docker exec -u git gitvault-gitea gitea admin user create "
        f"--admin --username {USER} --password '{PASS}' "
        f"--email {USER}@gitvault.local --must-change-password=false"
    )
    code, out, err = run_ssh(c, create_user_cmd)
    print("Admin user create:", code, out.strip(), err.strip())
    c.close()


if __name__ == "__main__":
    main()

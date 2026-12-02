import asyncio
import base64
import fnmatch
import json
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
import urllib.parse
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
TMP_DIR = DATA_DIR / "tmp_assets"
TMP_DIR.mkdir(parents=True, exist_ok=True)
GIT_SYNC_DIR = DATA_DIR / "tmp_git_sync"
GIT_SYNC_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "gitvault.db"

GITEA_INTERNAL_URL = os.environ.get("GITEA_INTERNAL_URL", "http://gitvault-gitea:3000").rstrip("/")
GITEA_PUBLIC_URL = os.environ.get("GITEA_PUBLIC_URL", "http://localhost:3089").rstrip("/")
PORTAL_PUBLIC_URL = os.environ.get("PORTAL_PUBLIC_URL", "http://localhost:3088").rstrip("/")
GITEA_ADMIN_USER = os.environ.get("GITEA_ADMIN_USER", "admin")
GITEA_ADMIN_PASS = os.environ.get("GITEA_ADMIN_PASS", "")
GITEA_STARS_ORG = os.environ.get("GITEA_STARS_ORG", "stars")
GITEA_PERSONAL_OWNER = os.environ.get("GITEA_PERSONAL_OWNER", "admin")

DEFAULT_SETTINGS = {
    "github_token": "",
    # Personal GitHub Account & Bidirectional Sync Settings
    "gh_user_login": "",
    "gh_user_name": "",
    "gh_user_avatar": "",
    "gh_user_scopes": "",
    "gh_connected_at": "",
    "gh_bidir_enabled": True,
    "gh_pull_own_repos": True,
    "gh_push_local_repos": True,
    "gh_sync_releases": True,
    "gh_include_forks": False,
    # GitHub Upload Privacy & Desensitization Rules (上传 GitHub 自动脱敏防护)
    "gh_sanitize_enabled": True,            # 上传 GitHub 自动脱敏总开关（默认开启）
    "gh_sanitize_strip_env_files": True,    # 自动剔除 .env / *.pem / *.key / id_rsa 等敏感凭据文件
    "gh_sanitize_redact_secrets": True,     # 自动打码 Token / API Key / 私钥块 / URL 内嵌密码
    "gh_sanitize_redact_ips_paths": True,   # 自动脱敏内网私有 IP 与本机用户目录路径
    "gh_sanitize_noreply_email": True,      # 提交至 GitHub 时自动改用 users.noreply.github.com 隐私邮箱
    "gh_sanitize_custom_words": "",         # 自定义脱敏词库（逗号或换行分隔，支持 原词=>替换词）
    "gh_auto_ensure_release": True,         # 上传 GitHub 时自动确保具备完整语义化 Tag 与 Release 制品包
    # Sync Rules & Rate-Limit Protection (Ordinary GitHub Account Safe Defaults!)
    "sync_paused": False,
    "max_concurrent_syncs": 1,          # 默认串行 1 个并发，避免并发克隆/API 突发触发风控
    "repo_cooldown_seconds": 8,         # 每同步完一个项目自动冷却 8 秒再拉下一个
    "api_delay_ms": 400,                # GitHub API 单次请求最小间隔 400ms
    "asset_delay_seconds": 2,           # 每个 Release 附件传输间隔 2 秒
    "max_repos_per_cycle": 8,           # 单轮自动巡检最多排队 8 个最久未更新的仓库（0=不限）
    "min_remaining_quota": 300,         # GitHub API 剩余配额低于 300 时自动暂停后台巡检
    "smart_skip_unchanged": True,       # 上游无新提交且无新 Release 时秒级跳过
    "sync_interval_hours": 6,           # 个人项目自动巡检周期（小时）
    "stars_sync_interval_hours": 24,    # 好项目集锦自动巡检周期（小时）
    "quiet_hours_enabled": False,       # 错峰静默时段开关
    "quiet_hours_start": 9,             # 静默时段开始小时 (0-23)
    "quiet_hours_end": 18,              # 静默时段结束小时 (0-23)
    # Release & Asset Scope Rules
    "download_release_assets": True,
    "max_asset_size_mb": 0,             # 0 = 不限单文件大小
    "max_releases_per_repo": 10,        # 默认每库同步最近 10 个 Release（0 = 全部历史版本）
    "skip_asset_patterns": ".sha256,.sha512,.sig,.asc,.sbom",
    # AI Summary Settings
    "llm_enabled": True,
    "llm_base_url": os.environ.get("DEFAULT_LLM_BASE_URL", "https://api.openai.com/v1"),
    "llm_api_key": os.environ.get("DEFAULT_LLM_API_KEY", ""),
    "llm_model": os.environ.get("DEFAULT_LLM_MODEL", "gpt-4o-mini"),
}

SYNC_PRESETS: dict[str, dict[str, Any]] = {
    "safe": {
        "max_concurrent_syncs": 1,
        "repo_cooldown_seconds": 10,
        "api_delay_ms": 500,
        "asset_delay_seconds": 3,
        "max_repos_per_cycle": 6,
        "min_remaining_quota": 400,
        "smart_skip_unchanged": True,
        "sync_interval_hours": 6,
        "stars_sync_interval_hours": 24,
        "max_releases_per_repo": 10,
        "skip_asset_patterns": ".sha256,.sha512,.sig,.asc,.sbom",
    },
    "balanced": {
        "max_concurrent_syncs": 1,
        "repo_cooldown_seconds": 5,
        "api_delay_ms": 300,
        "asset_delay_seconds": 1,
        "max_repos_per_cycle": 12,
        "min_remaining_quota": 200,
        "smart_skip_unchanged": True,
        "sync_interval_hours": 4,
        "stars_sync_interval_hours": 12,
        "max_releases_per_repo": 25,
        "skip_asset_patterns": ".sha256,.sha512,.sig,.asc",
    },
    "full": {
        "max_concurrent_syncs": 2,
        "repo_cooldown_seconds": 2,
        "api_delay_ms": 150,
        "asset_delay_seconds": 0,
        "max_repos_per_cycle": 0,
        "min_remaining_quota": 100,
        "smart_skip_unchanged": False,
        "sync_interval_hours": 3,
        "stars_sync_interval_hours": 6,
        "max_releases_per_repo": 0,
        "skip_asset_patterns": "",
    },
}

CATEGORIES = [
    "AI / 大模型",
    "开发工具 / CLI",
    "Web / 前端",
    "后端 / 架构",
    "运维 / 容器",
    "音视频 / 创意",
    "数据 / 爬虫",
    "安全 / 逆向",
    "个人项目",
    "其他好物",
]

DB_LOCK = threading.RLock()
SYNC_QUEUE: asyncio.Queue[int] = asyncio.Queue()
QUEUED_IDS: set[int] = set()
ACTIVE_SYNC_IDS: set[int] = set()
RECONCILE_LOCK = asyncio.Lock()

# GitHub API Pacing & Live Rate-Limit State
GH_API_LOCK = asyncio.Lock()
LAST_GH_API_TS: float = 0.0
GH_RATE_LIMIT: dict[str, Any] = {
    "limit": 5000,
    "remaining": 5000,
    "used": 0,
    "reset_ts": 0,
    "reset_time": "",
    "updated_at": "",
    "throttled_until_ts": 0,
}


def now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), timeout=15, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=10000;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db():
    with DB_LOCK:
        conn = get_conn()
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS projects (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL DEFAULT 'github_star',
                source_url TEXT DEFAULT '',
                gh_owner TEXT DEFAULT '',
                gh_repo TEXT DEFAULT '',
                gitea_owner TEXT NOT NULL,
                gitea_repo TEXT NOT NULL,
                title TEXT NOT NULL,
                description TEXT DEFAULT '',
                ai_summary TEXT DEFAULT '',
                personal_note TEXT DEFAULT '',
                local_path TEXT DEFAULT '',
                category TEXT DEFAULT '未分类',
                tags_json TEXT DEFAULT '[]',
                language TEXT DEFAULT '',
                license_name TEXT DEFAULT '',
                stars_count INTEGER DEFAULT 0,
                forks_count INTEGER DEFAULT 0,
                latest_release_tag TEXT DEFAULT '',
                releases_count INTEGER DEFAULT 0,
                tags_count INTEGER DEFAULT 0,
                assets_count INTEGER DEFAULT 0,
                assets_total_bytes INTEGER DEFAULT 0,
                sync_status TEXT DEFAULT 'queued',
                sync_step TEXT DEFAULT '',
                last_error TEXT DEFAULT '',
                pinned INTEGER DEFAULT 0,
                auto_sync INTEGER DEFAULT 1,
                is_private INTEGER DEFAULT 0,
                gh_sync INTEGER DEFAULT 1,
                gh_synced_at TEXT DEFAULT '',
                upstream_updated_at TEXT DEFAULT '',
                last_synced_at TEXT DEFAULT '',
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_projects_kind ON projects(kind);
            CREATE INDEX IF NOT EXISTS idx_projects_gh ON projects(gh_owner, gh_repo);

            CREATE TABLE IF NOT EXISTS sync_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                project_id INTEGER,
                project_title TEXT DEFAULT '',
                level TEXT DEFAULT 'info',
                message TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS settings (
                k TEXT PRIMARY KEY,
                v TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS gh_sync_state (
                project_id INTEGER NOT NULL,
                branch TEXT NOT NULL,
                gt_sha TEXT NOT NULL DEFAULT '',
                gh_sha TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL,
                PRIMARY KEY (project_id, branch)
            );
            """
        )
        existing_cols = {r["name"] for r in conn.execute("PRAGMA table_info(projects)").fetchall()}
        if "gh_sync" not in existing_cols:
            conn.execute("ALTER TABLE projects ADD COLUMN gh_sync INTEGER DEFAULT 1")
            conn.execute("UPDATE projects SET gh_sync = 0 WHERE kind = 'personal' AND lower(gitea_repo) = 'gitvault'")
        if "gh_synced_at" not in existing_cols:
            conn.execute("ALTER TABLE projects ADD COLUMN gh_synced_at TEXT DEFAULT ''")

        for k, v in DEFAULT_SETTINGS.items():
            cur = conn.execute("SELECT k FROM settings WHERE k = ?", (k,)).fetchone()
            if not cur:
                conn.execute("INSERT INTO settings(k, v) VALUES (?, ?)", (k, json.dumps(v, ensure_ascii=False)))

        conn.execute("UPDATE projects SET sync_status = 'queued', sync_step = '等待重新同步' WHERE sync_status = 'syncing'")
        conn.commit()
        conn.close()


def get_settings() -> dict[str, Any]:
    conn = get_conn()
    try:
        rows = conn.execute("SELECT k, v FROM settings").fetchall()
    finally:
        conn.close()
    res = dict(DEFAULT_SETTINGS)
    for r in rows:
        try:
            res[r["k"]] = json.loads(r["v"])
        except Exception:
            res[r["k"]] = r["v"]
    return res


def save_settings(updates: dict[str, Any]) -> dict[str, Any]:
    with DB_LOCK:
        conn = get_conn()
        try:
            for k, v in updates.items():
                if k in DEFAULT_SETTINGS:
                    conn.execute(
                        "INSERT INTO settings(k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
                        (k, json.dumps(v, ensure_ascii=False)),
                    )
            conn.commit()
        finally:
            conn.close()
    return get_settings()


def add_log(project_id: Optional[int], project_title: str, level: str, message: str):
    with DB_LOCK:
        conn = get_conn()
        try:
            conn.execute(
                "INSERT INTO sync_logs(project_id, project_title, level, message, created_at) VALUES (?, ?, ?, ?, ?)",
                (project_id, project_title, level, message, now_str()),
            )
            conn.execute(
                "DELETE FROM sync_logs WHERE id NOT IN (SELECT id FROM sync_logs ORDER BY id DESC LIMIT 500)"
            )
            conn.commit()
        finally:
            conn.close()


def update_project_fields(project_id: int, **fields):
    if not fields:
        return
    cols = ", ".join(f"{k} = ?" for k in fields.keys())
    vals = list(fields.values()) + [project_id]
    with DB_LOCK:
        conn = get_conn()
        try:
            conn.execute(f"UPDATE projects SET {cols} WHERE id = ?", vals)
            conn.commit()
        finally:
            conn.close()


def get_gitea_token() -> str:
    token_file = DATA_DIR / "gitea_token.txt"
    if token_file.exists():
        tok = token_file.read_text(encoding="utf-8").strip()
        if tok:
            return tok
    return ""


def gitea_headers() -> dict[str, str]:
    tok = get_gitea_token()
    if tok:
        return {"Authorization": f"token {tok}", "Accept": "application/json"}
    basic = base64.b64encode(f"{GITEA_ADMIN_USER}:{GITEA_ADMIN_PASS}".encode()).decode()
    return {"Authorization": f"Basic {basic}", "Accept": "application/json"}


def github_headers(token: str = "") -> dict[str, str]:
    h = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "GitVault-SelfHosted-Archiver/2.1",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if token.strip():
        h["Authorization"] = f"Bearer {token.strip()}"
    return h


def _record_gh_ratelimit_headers(headers: httpx.Headers):
    try:
        if "x-ratelimit-limit" in headers:
            GH_RATE_LIMIT["limit"] = int(headers["x-ratelimit-limit"])
        if "x-ratelimit-remaining" in headers:
            GH_RATE_LIMIT["remaining"] = int(headers["x-ratelimit-remaining"])
        if "x-ratelimit-used" in headers:
            GH_RATE_LIMIT["used"] = int(headers["x-ratelimit-used"])
        if "x-ratelimit-reset" in headers:
            rts = int(headers["x-ratelimit-reset"])
            GH_RATE_LIMIT["reset_ts"] = rts
            GH_RATE_LIMIT["reset_time"] = datetime.fromtimestamp(rts).strftime("%H:%M:%S")
        GH_RATE_LIMIT["updated_at"] = now_str()
    except Exception:
        pass


async def gh_api_request(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    token: str = "",
    delay_ms: Optional[int] = None,
    **kwargs,
) -> httpx.Response:
    """
    Centralized paced GitHub API request wrapper:
    - Enforces minimum inter-request interval (api_delay_ms) to prevent Secondary Rate Limits
    - Tracks live x-ratelimit-* quota headers
    - Automatically backs off and retries once on 403/429 secondary rate limits
    """
    global LAST_GH_API_TS
    if delay_ms is None:
        cfg = get_settings()
        delay_ms = max(0, int(cfg.get("api_delay_ms") or 0))

    async with GH_API_LOCK:
        if GH_RATE_LIMIT["throttled_until_ts"] > time.time():
            wait_t = min(60.0, GH_RATE_LIMIT["throttled_until_ts"] - time.time())
            if wait_t > 0:
                await asyncio.sleep(wait_t)

        if delay_ms > 0:
            elapsed = time.time() - LAST_GH_API_TS
            need_sleep = (delay_ms / 1000.0) - elapsed
            if need_sleep > 0:
                await asyncio.sleep(need_sleep)
        LAST_GH_API_TS = time.time()

    hdrs = kwargs.pop("headers", None) or github_headers(token)
    resp = await client.request(method, url, headers=hdrs, **kwargs)
    _record_gh_ratelimit_headers(resp.headers)

    if resp.status_code in (403, 429):
        body_low = resp.text[:400].lower()
        retry_after = resp.headers.get("retry-after")
        if retry_after or "rate limit" in body_low or "abuse" in body_low:
            wait_sec = 30
            if retry_after and retry_after.isdigit():
                wait_sec = min(90, max(5, int(retry_after)))
            elif GH_RATE_LIMIT["remaining"] == 0 and GH_RATE_LIMIT["reset_ts"] > time.time():
                wait_sec = min(90, max(10, int(GH_RATE_LIMIT["reset_ts"] - time.time())))
            GH_RATE_LIMIT["throttled_until_ts"] = time.time() + wait_sec
            add_log(
                None,
                "GitHub 限速保护",
                "error",
                f"检测到 GitHub API 限流响应 ({resp.status_code})，已自动退避休眠 {wait_sec} 秒保护账号",
            )
            await asyncio.sleep(wait_sec)
            resp = await client.request(method, url, headers=hdrs, **kwargs)
            _record_gh_ratelimit_headers(resp.headers)

    return resp


async def refresh_gh_rate_limit_free() -> dict[str, Any]:
    """Calls GitHub /rate_limit endpoint (consumes 0 quota!) to refresh exact numbers."""
    cfg = get_settings()
    tok = cfg.get("github_token", "")
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get("https://api.github.com/rate_limit", headers=github_headers(tok))
            if r.status_code == 200:
                core = (r.json().get("resources") or {}).get("core") or {}
                GH_RATE_LIMIT["limit"] = int(core.get("limit") or GH_RATE_LIMIT["limit"])
                GH_RATE_LIMIT["remaining"] = int(core.get("remaining") if core.get("remaining") is not None else GH_RATE_LIMIT["remaining"])
                GH_RATE_LIMIT["used"] = int(core.get("used") or 0)
                rts = int(core.get("reset") or 0)
                if rts:
                    GH_RATE_LIMIT["reset_ts"] = rts
                    GH_RATE_LIMIT["reset_time"] = datetime.fromtimestamp(rts).strftime("%H:%M:%S")
                GH_RATE_LIMIT["updated_at"] = now_str()
    except Exception:
        pass
    return dict(GH_RATE_LIMIT)


def should_skip_asset_name(asset_name: str, patterns_csv: str) -> bool:
    if not patterns_csv or not patterns_csv.strip():
        return False
    low_name = asset_name.lower()
    for raw_p in re.split(r"[,，;；\s]+", patterns_csv):
        pat = raw_p.strip().lower()
        if not pat:
            continue
        if pat.startswith("*"):
            if fnmatch.fnmatch(low_name, pat):
                return True
        elif pat.startswith("."):
            if low_name.endswith(pat):
                return True
        elif pat in low_name:
            return True
    return False


def is_in_quiet_hours(cfg: dict[str, Any]) -> bool:
    if not cfg.get("quiet_hours_enabled"):
        return False
    start_h = int(cfg.get("quiet_hours_start") or 0) % 24
    end_h = int(cfg.get("quiet_hours_end") or 0) % 24
    cur_h = datetime.now().hour
    if start_h == end_h:
        return False
    if start_h < end_h:
        return start_h <= cur_h < end_h
    return cur_h >= start_h or cur_h < end_h


def is_quota_below_floor(cfg: dict[str, Any]) -> bool:
    floor = int(cfg.get("min_remaining_quota") or 0)
    if floor <= 0 or not GH_RATE_LIMIT["updated_at"]:
        return False
    if GH_RATE_LIMIT["remaining"] < floor and GH_RATE_LIMIT["reset_ts"] > time.time():
        return True
    return False


RESERVED_GH_OWNERS = {
    "settings", "orgs", "topics", "trending", "explore", "marketplace",
    "pulls", "issues", "notifications", "login", "signup", "search",
    "sponsors", "features", "pricing", "about", "collections",
}


def parse_github_input(raw: str) -> Optional[tuple[str, str]]:
    s = raw.strip()
    if not s:
        return None
    m_ssh = re.match(r"^git@github\.com:([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+?)(?:\.git)?$", s)
    if m_ssh:
        owner, repo = m_ssh.group(1), m_ssh.group(2)
        if owner.lower() not in RESERVED_GH_OWNERS:
            return owner, repo
        return None
    m_url = re.search(r"github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)", s)
    if m_url:
        owner = m_url.group(1)
        repo = re.sub(r"\.(git|wiki)$", "", m_url.group(2), flags=re.I)
        if owner.lower() not in RESERVED_GH_OWNERS and repo:
            return owner, repo
        return None
    m_short = re.match(r"^([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)$", s)
    if m_short:
        owner = m_short.group(1)
        repo = re.sub(r"\.(git|wiki)$", "", m_short.group(2), flags=re.I)
        if owner.lower() not in RESERVED_GH_OWNERS and repo:
            return owner, repo
    return None


def human_bytes(num: int) -> str:
    val = float(num or 0)
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if val < 1024.0 or unit == "TB":
            return f"{val:.1f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024.0
    return f"{val:.1f} TB"


def serialize_project(row: sqlite3.Row) -> dict[str, Any]:
    d = dict(row)
    try:
        d["tags"] = json.loads(d.pop("tags_json", "[]") or "[]")
    except Exception:
        d["tags"] = []
    d["pinned"] = bool(d.get("pinned"))
    d["auto_sync"] = bool(d.get("auto_sync"))
    d["is_private"] = bool(d.get("is_private"))
    d["gh_sync"] = bool(d.get("gh_sync", 1))
    d["gitea_web_url"] = f"{GITEA_PUBLIC_URL}/{d['gitea_owner']}/{d['gitea_repo']}"
    d["gitea_releases_url"] = f"{GITEA_PUBLIC_URL}/{d['gitea_owner']}/{d['gitea_repo']}/releases"
    d["gitea_tags_url"] = f"{GITEA_PUBLIC_URL}/{d['gitea_owner']}/{d['gitea_repo']}/tags"
    d["clone_http_url"] = f"{GITEA_PUBLIC_URL}/{d['gitea_owner']}/{d['gitea_repo']}.git"
    if d.get("gh_owner") and d.get("gh_repo"):
        d["github_web_url"] = f"https://github.com/{d['gh_owner']}/{d['gh_repo']}"
    else:
        d["github_web_url"] = d.get("source_url") or ""
    d["assets_human_size"] = human_bytes(d.get("assets_total_bytes") or 0)
    return d


async def ensure_gitea_ready():
    async with httpx.AsyncClient(timeout=15) as client:
        basic = base64.b64encode(f"{GITEA_ADMIN_USER}:{GITEA_ADMIN_PASS}".encode()).decode()
        headers = {"Authorization": f"Basic {basic}", "Content-Type": "application/json"}
        for _ in range(20):
            try:
                r = await client.get(f"{GITEA_INTERNAL_URL}/api/v1/version")
                if r.status_code == 200:
                    break
            except Exception:
                pass
            await asyncio.sleep(2)

        if not get_gitea_token():
            r_toks = await client.get(f"{GITEA_INTERNAL_URL}/api/v1/users/{GITEA_ADMIN_USER}/tokens", headers=headers)
            if r_toks.status_code == 200:
                for t in r_toks.json():
                    if t.get("name") == "gitvault-portal-auto":
                        await client.delete(
                            f"{GITEA_INTERNAL_URL}/api/v1/users/{GITEA_ADMIN_USER}/tokens/{t['id']}",
                            headers=headers,
                        )
            r_new = await client.post(
                f"{GITEA_INTERNAL_URL}/api/v1/users/{GITEA_ADMIN_USER}/tokens",
                headers=headers,
                json={"name": "gitvault-portal-auto", "scopes": ["all"]},
            )
            if r_new.status_code in (200, 201):
                (DATA_DIR / "gitea_token.txt").write_text(r_new.json()["sha1"], encoding="utf-8")

        r_org = await client.get(f"{GITEA_INTERNAL_URL}/api/v1/orgs/{GITEA_STARS_ORG}", headers=gitea_headers())
        if r_org.status_code != 200:
            await client.post(
                f"{GITEA_INTERNAL_URL}/api/v1/orgs",
                headers=gitea_headers(),
                json={
                    "username": GITEA_STARS_ORG,
                    "full_name": "GitHub 好项目集锦",
                    "description": "自动镜像归档的 GitHub 优秀开源项目（含源码、全部分支、Tag 与全量 Release 附件）",
                    "visibility": "public",
                },
            )


async def generate_ai_summary(
    title: str,
    description: str,
    language: str,
    topics: list[str],
    readme_text: str,
    is_personal: bool = False,
) -> dict[str, Any]:
    cfg = get_settings()
    fallback_summary = description.strip()
    if not fallback_summary and readme_text.strip():
        lines = [
            ln.strip("#*>- \t")
            for ln in readme_text.splitlines()
            if ln.strip() and not ln.strip().startswith(("![", "[![", "<img", "<div", "<p", "```"))
        ]
        fallback_summary = " ".join(lines[:3])[:260]

    if not cfg.get("llm_enabled") or not cfg.get("llm_base_url"):
        return {
            "summary": fallback_summary,
            "category": "个人项目" if is_personal else "",
            "tags": topics[:6],
        }

    cat_choices = " | ".join(CATEGORIES)
    prompt = f"""你是一个资深开源项目整理专家。请根据以下仓库信息，生成便于日后快速回忆的中文卡片摘要与分类标签。
项目名: {title}
原始简介: {description}
主要语言: {language}
已有Topics: {', '.join(topics[:10])}
是否个人自研项目: {'是' if is_personal else '否'}
README节选:
{readme_text[:3500]}

请严格只输出合法的 JSON 对象（不要加 ```json 代码块），格式如下：
{{
  "summary": "用2~3句精炼中文说明：1) 它到底解决什么问题；2) 核心亮点/技术栈；3) 什么时候我该想起用它（控制在160字以内）",
  "category": "从 [{cat_choices}] 中选最贴切的一个",
  "tags": ["3到5个简短中文或英文关键词标签"]
}}"""

    headers = {"Content-Type": "application/json"}
    if cfg.get("llm_api_key"):
        headers["Authorization"] = f"Bearer {cfg['llm_api_key']}"

    try:
        async with httpx.AsyncClient(timeout=35) as client:
            resp = await client.post(
                f"{cfg['llm_base_url'].rstrip('/')}/chat/completions",
                headers=headers,
                json={
                    "model": cfg.get("llm_model") or "deepseek-flash",
                    "messages": [{"role": "user", "content": prompt}],
                    "temperature": 0.2,
                    "max_tokens": 500,
                },
            )
            if resp.status_code == 200:
                content = resp.json()["choices"][0]["message"]["content"].strip()
                content = re.sub(r"^```(?:json)?\s*", "", content)
                content = re.sub(r"\s*```$", "", content)
                m = re.search(r"\{[\s\S]*\}", content)
                if m:
                    parsed = json.loads(m.group(0))
                    return {
                        "summary": str(parsed.get("summary") or fallback_summary).strip(),
                        "category": str(parsed.get("category") or ("个人项目" if is_personal else "其他好物")).strip(),
                        "tags": [str(x).strip() for x in (parsed.get("tags") or []) if str(x).strip()][:6],
                    }
    except Exception:
        pass

    return {
        "summary": fallback_summary,
        "category": "个人项目" if is_personal else "其他好物",
        "tags": topics[:5],
    }


async def fetch_gitea_readme_and_stats(client: httpx.AsyncClient, owner: str, repo: str) -> tuple[str, int, str]:
    readme_text = ""
    tags_count = 0
    primary_lang = ""
    headers = gitea_headers()

    try:
        r_rd = await client.get(f"{GITEA_INTERNAL_URL}/api/v1/repos/{owner}/{repo}/readme", headers=headers)
        if r_rd.status_code == 200:
            b64 = r_rd.json().get("content", "")
            if b64:
                readme_text = base64.b64decode(b64).decode("utf-8", errors="replace")
    except Exception:
        pass

    try:
        page = 1
        while page <= 10:
            r_tags = await client.get(
                f"{GITEA_INTERNAL_URL}/api/v1/repos/{owner}/{repo}/tags?limit=50&page={page}",
                headers=headers,
            )
            if r_tags.status_code != 200:
                break
            arr = r_tags.json()
            if not isinstance(arr, list) or not arr:
                break
            tags_count += len(arr)
            if len(arr) < 50:
                break
            page += 1
    except Exception:
        pass

    try:
        r_lang = await client.get(f"{GITEA_INTERNAL_URL}/api/v1/repos/{owner}/{repo}/languages", headers=headers)
        if r_lang.status_code == 200 and isinstance(r_lang.json(), dict) and r_lang.json():
            langs = r_lang.json()
            primary_lang = max(langs.items(), key=lambda kv: kv[1])[0]
    except Exception:
        pass

    return readme_text, tags_count, primary_lang


async def count_gitea_releases_and_assets(client: httpx.AsyncClient, owner: str, repo: str) -> tuple[str, int, int, int]:
    latest_tag = ""
    total_rels = 0
    total_assets = 0
    total_bytes = 0
    page = 1
    while True:
        r_gt = await client.get(
            f"{GITEA_INTERNAL_URL}/api/v1/repos/{owner}/{repo}/releases?limit=50&page={page}",
            headers=gitea_headers(),
        )
        if r_gt.status_code != 200:
            break
        arr = r_gt.json()
        if not isinstance(arr, list) or not arr:
            break
        total_rels += len(arr)
        if not latest_tag and page == 1 and arr:
            latest_tag = arr[0].get("tag_name", "")
        for rel in arr:
            for a in (rel.get("assets") or []):
                total_assets += 1
                total_bytes += int(a.get("size") or 0)
        if len(arr) < 50:
            break
        page += 1
    return latest_tag, total_rels, total_assets, total_bytes


async def sync_github_releases_to_gitea(
    project_id: int,
    project_title: str,
    gh_owner: str,
    gh_repo: str,
    gitea_owner: str,
    gitea_repo: str,
    cfg: dict[str, Any],
    add_origin_header: bool = True,
) -> tuple[str, int, int, int]:
    """Pull missing GitHub Releases (notes + binary assets) into local Gitea with rate-limit pacing."""
    gh_tok = cfg.get("github_token", "")
    download_assets = bool(cfg.get("download_release_assets", True))
    max_asset_mb = int(cfg.get("max_asset_size_mb") or 0)
    max_releases = int(cfg.get("max_releases_per_repo") or 0)
    asset_delay = max(0, int(cfg.get("asset_delay_seconds") or 0))
    skip_patterns = str(cfg.get("skip_asset_patterns") or "")

    gh_releases: list[dict[str, Any]] = []
    per_page = min(50, max_releases) if max_releases > 0 else 50
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as gh_client:
        page = 1
        while True:
            r = await gh_api_request(
                gh_client,
                "GET",
                f"https://api.github.com/repos/{gh_owner}/{gh_repo}/releases?per_page={per_page}&page={page}",
                token=gh_tok,
            )
            if r.status_code != 200:
                break
            batch = r.json()
            if not isinstance(batch, list) or not batch:
                break
            for item in batch:
                if not item.get("draft"):
                    gh_releases.append(item)
            if max_releases > 0 and len(gh_releases) >= max_releases:
                gh_releases = gh_releases[:max_releases]
                break
            if len(batch) < per_page:
                break
            page += 1

    latest_tag = gh_releases[0].get("tag_name", "") if gh_releases else ""

    async with httpx.AsyncClient(timeout=120) as gt_client:
        existing_by_tag: dict[str, dict[str, Any]] = {}
        page = 1
        while True:
            r_gt = await gt_client.get(
                f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/releases?limit=50&page={page}",
                headers=gitea_headers(),
            )
            if r_gt.status_code != 200:
                break
            arr = r_gt.json()
            if not isinstance(arr, list) or not arr:
                break
            for rel in arr:
                tname = rel.get("tag_name")
                if tname:
                    existing_by_tag[tname] = rel
            if len(arr) < 50:
                break
            page += 1

        new_rel_cnt = 0
        new_asset_cnt = 0

        for idx, gh_rel in enumerate(reversed(gh_releases), start=1):
            tag_name = gh_rel.get("tag_name") or ""
            if not tag_name:
                continue
            rel_title = gh_rel.get("name") or tag_name
            pub_at = gh_rel.get("published_at") or gh_rel.get("created_at") or ""
            gh_html_url = gh_rel.get("html_url") or f"https://github.com/{gh_owner}/{gh_repo}/releases/tag/{tag_name}"
            raw_body = gh_rel.get("body") or ""
            if add_origin_header:
                header_note = f"> 原始 GitHub Release: [{tag_name}]({gh_html_url})"
                if pub_at:
                    header_note += f" · 发布时间: `{pub_at}`"
                full_body = f"{header_note}\n\n{raw_body}".strip()
            else:
                full_body = raw_body

            gt_rel = existing_by_tag.get(tag_name)
            if not gt_rel:
                update_project_fields(
                    project_id,
                    sync_step=f"正在从云端同步 Release ({idx}/{len(gh_releases)}): {tag_name}",
                )
                r_create = await gt_client.post(
                    f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/releases",
                    headers=gitea_headers(),
                    json={
                        "tag_name": tag_name,
                        "name": rel_title,
                        "body": full_body,
                        "draft": False,
                        "prerelease": bool(gh_rel.get("prerelease", False)),
                    },
                )
                if r_create.status_code in (200, 201):
                    gt_rel = r_create.json()
                    existing_by_tag[tag_name] = gt_rel
                    new_rel_cnt += 1
                else:
                    continue

            if not download_assets:
                continue

            rel_id = gt_rel.get("id")
            existing_assets = {a.get("name"): a for a in (gt_rel.get("assets") or [])}
            gh_assets = gh_rel.get("assets") or []

            for a_idx, asset in enumerate(gh_assets, start=1):
                aname = asset.get("name") or ""
                asize = int(asset.get("size") or 0)
                dl_url = asset.get("browser_download_url") or ""
                asset_api_url = asset.get("url") or ""
                if not aname or not (dl_url or asset_api_url):
                    continue
                if should_skip_asset_name(aname, skip_patterns):
                    continue
                if aname in existing_assets:
                    ex_size = int(existing_assets[aname].get("size") or 0)
                    if ex_size > 0 and (asize == 0 or ex_size == asize):
                        continue
                if max_asset_mb > 0 and asize > max_asset_mb * 1024 * 1024:
                    continue

                update_project_fields(
                    project_id,
                    sync_step=f"归档 {tag_name} 附件 [{a_idx}/{len(gh_assets)}]: {aname} ({human_bytes(asize)})",
                )
                tmp_fd, tmp_path_str = tempfile.mkstemp(prefix="gv_asset_", dir=str(TMP_DIR))
                os.close(tmp_fd)
                tmp_path = Path(tmp_path_str)
                try:
                    if gh_tok.strip() and asset_api_url:
                        target_dl_url = asset_api_url
                        dl_headers = {
                            "Authorization": f"Bearer {gh_tok.strip()}",
                            "Accept": "application/octet-stream",
                            "User-Agent": "GitVault-SelfHosted-Archiver/2.1",
                        }
                    else:
                        target_dl_url = dl_url
                        dl_headers = {"User-Agent": "GitVault-SelfHosted-Archiver/2.1"}

                    async with httpx.AsyncClient(
                        timeout=httpx.Timeout(connect=30.0, read=600.0, write=600.0, pool=30.0),
                        follow_redirects=True,
                    ) as dl_client:
                        async with dl_client.stream("GET", target_dl_url, headers=dl_headers) as stream_resp:
                            _record_gh_ratelimit_headers(stream_resp.headers)
                            stream_resp.raise_for_status()
                            with open(tmp_path, "wb") as out_f:
                                async for chunk in stream_resp.aiter_bytes(chunk_size=1024 * 256):
                                    out_f.write(chunk)
                                    await asyncio.sleep(0)

                    if aname in existing_assets and existing_assets[aname].get("id"):
                        await gt_client.delete(
                            f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/releases/{rel_id}/assets/{existing_assets[aname]['id']}",
                            headers=gitea_headers(),
                        )

                    q_name = urllib.parse.quote(aname, safe="")
                    up_url = f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/releases/{rel_id}/assets?name={q_name}"
                    async with httpx.AsyncClient(
                        timeout=httpx.Timeout(connect=30.0, read=1800.0, write=1800.0, pool=30.0)
                    ) as up_client:
                        with open(tmp_path, "rb") as up_f:
                            r_up = await up_client.post(
                                up_url,
                                headers=gitea_headers(),
                                files={"attachment": (aname, up_f, asset.get("content_type") or "application/octet-stream")},
                            )
                        if r_up.status_code in (200, 201):
                            new_asset_cnt += 1
                    if asset_delay > 0:
                        await asyncio.sleep(asset_delay)
                except Exception as exc:
                    add_log(project_id, project_title, "error", f"拉取附件 {tag_name}/{aname} 失败: {exc}")
                finally:
                    tmp_path.unlink(missing_ok=True)

        latest_t, total_rels, total_assets, total_bytes = await count_gitea_releases_and_assets(
            gt_client, gitea_owner, gitea_repo
        )
        if new_rel_cnt > 0 or new_asset_cnt > 0:
            add_log(
                project_id,
                project_title,
                "success",
                f"从 GitHub 同步 {new_rel_cnt} 个 Release、{new_asset_cnt} 个附件到本地",
            )
        return latest_t or latest_tag, total_rels, total_assets, total_bytes


async def sync_gitea_releases_to_github(
    project_id: int,
    project_title: str,
    gitea_owner: str,
    gitea_repo: str,
    gh_owner: str,
    gh_repo: str,
    gh_tok: str,
    cfg: dict[str, Any],
):
    """Push any local Gitea Releases + Binary Assets missing on personal GitHub up to GitHub."""
    if not gh_tok.strip():
        return

    asset_delay = max(0, int(cfg.get("asset_delay_seconds") or 0))
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
        gt_releases: list[dict[str, Any]] = []
        page = 1
        while True:
            r_gt = await client.get(
                f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/releases?limit=50&page={page}",
                headers=gitea_headers(),
            )
            if r_gt.status_code != 200:
                break
            arr = r_gt.json()
            if not isinstance(arr, list) or not arr:
                break
            gt_releases.extend([x for x in arr if not x.get("draft")])
            if len(arr) < 50:
                break
            page += 1

        if not gt_releases:
            return

        gh_by_tag: dict[str, dict[str, Any]] = {}
        page = 1
        while True:
            r_gh = await gh_api_request(
                client,
                "GET",
                f"https://api.github.com/repos/{gh_owner}/{gh_repo}/releases?per_page=50&page={page}",
                token=gh_tok,
            )
            if r_gh.status_code != 200:
                break
            arr = r_gh.json()
            if not isinstance(arr, list) or not arr:
                break
            for item in arr:
                if item.get("tag_name"):
                    gh_by_tag[item["tag_name"]] = item
            if len(arr) < 50:
                break
            page += 1

        pushed_rels = 0
        pushed_assets = 0

        for gt_rel in reversed(gt_releases):
            tag_name = gt_rel.get("tag_name") or ""
            if not tag_name:
                continue

            gh_rel = gh_by_tag.get(tag_name)
            rel_name_out = gt_rel.get("name") or tag_name
            rel_body_out = gt_rel.get("body") or ""
            if cfg.get("gh_sanitize_enabled", True):
                rel_name_out, _ = sanitize_text_for_github(rel_name_out, cfg)
                rel_body_out, _ = sanitize_text_for_github(rel_body_out, cfg)

            if not gh_rel:
                update_project_fields(project_id, sync_step=f"正在向个人 GitHub 发布脱敏 Release: {tag_name}...")
                r_create = await gh_api_request(
                    client,
                    "POST",
                    f"https://api.github.com/repos/{gh_owner}/{gh_repo}/releases",
                    token=gh_tok,
                    json={
                        "tag_name": tag_name,
                        "name": rel_name_out,
                        "body": rel_body_out,
                        "draft": False,
                        "prerelease": bool(gt_rel.get("prerelease", False)),
                    },
                )
                if r_create.status_code in (200, 201):
                    gh_rel = r_create.json()
                    gh_by_tag[tag_name] = gh_rel
                    pushed_rels += 1
                else:
                    add_log(
                        project_id,
                        project_title,
                        "error",
                        f"推送 Release {tag_name} 到 GitHub 失败 ({r_create.status_code}): {r_create.text[:180]}",
                    )
                    continue

            gh_rel_id = gh_rel.get("id")
            gh_existing_assets = {a.get("name"): a for a in (gh_rel.get("assets") or [])}

            for gt_asset in (gt_rel.get("assets") or []):
                aname = gt_asset.get("name") or ""
                asize = int(gt_asset.get("size") or 0)
                dl_url = gt_asset.get("browser_download_url") or ""
                if dl_url.startswith(GITEA_PUBLIC_URL):
                    dl_url = GITEA_INTERNAL_URL + dl_url[len(GITEA_PUBLIC_URL):]
                if not aname or not dl_url:
                    continue
                if aname in gh_existing_assets:
                    ex_size = int(gh_existing_assets[aname].get("size") or 0)
                    if ex_size > 0 and (asize == 0 or ex_size == asize):
                        continue
                if asize >= 2000 * 1024 * 1024:
                    add_log(project_id, project_title, "info", f"跳过超过 GitHub 2GB 上限的附件: {aname}")
                    continue

                update_project_fields(
                    project_id,
                    sync_step=f"正在上传 Release 附件至 GitHub: {aname} ({human_bytes(asize)})",
                )
                tmp_fd, tmp_path_str = tempfile.mkstemp(prefix="gv_up_", dir=str(TMP_DIR))
                os.close(tmp_fd)
                tmp_path = Path(tmp_path_str)
                try:
                    async with httpx.AsyncClient(
                        timeout=httpx.Timeout(connect=30.0, read=600.0, write=600.0, pool=30.0),
                        follow_redirects=True,
                    ) as dl_client:
                        async with dl_client.stream("GET", dl_url, headers=gitea_headers()) as sr:
                            sr.raise_for_status()
                            with open(tmp_path, "wb") as f_out:
                                async for chunk in sr.aiter_bytes(chunk_size=1024 * 256):
                                    f_out.write(chunk)
                                    await asyncio.sleep(0)

                    if aname in gh_existing_assets and gh_existing_assets[aname].get("id"):
                        await gh_api_request(
                            client,
                            "DELETE",
                            f"https://api.github.com/repos/{gh_owner}/{gh_repo}/releases/assets/{gh_existing_assets[aname]['id']}",
                            token=gh_tok,
                        )

                    qname = urllib.parse.quote(aname, safe="")
                    gh_up_url = f"https://uploads.github.com/repos/{gh_owner}/{gh_repo}/releases/{gh_rel_id}/assets?name={qname}"
                    file_size = tmp_path.stat().st_size

                    async def file_ByteStream(p: Path):
                        with open(p, "rb") as fp:
                            while True:
                                chunk = fp.read(1024 * 256)
                                if not chunk:
                                    break
                                yield chunk
                                await asyncio.sleep(0)

                    up_headers = github_headers(gh_tok)
                    up_headers["Content-Type"] = "application/octet-stream"
                    up_headers["Content-Length"] = str(file_size)

                    async with httpx.AsyncClient(
                        timeout=httpx.Timeout(connect=30.0, read=1800.0, write=1800.0, pool=30.0)
                    ) as gh_up_client:
                        r_up = await gh_up_client.post(gh_up_url, headers=up_headers, content=file_ByteStream(tmp_path))
                        _record_gh_ratelimit_headers(r_up.headers)
                        if r_up.status_code in (200, 201):
                            pushed_assets += 1
                        else:
                            add_log(
                                project_id,
                                project_title,
                                "error",
                                f"上传附件 {aname} 到 GitHub 失败 ({r_up.status_code}): {r_up.text[:160]}",
                            )
                    if asset_delay > 0:
                        await asyncio.sleep(asset_delay)
                except Exception as exc:
                    add_log(project_id, project_title, "error", f"上传附件 {aname} 到 GitHub 异常: {exc}")
                finally:
                    tmp_path.unlink(missing_ok=True)

        if pushed_rels > 0 or pushed_assets > 0:
            add_log(
                project_id,
                project_title,
                "success",
                f"已向个人 GitHub 同步推送 {pushed_rels} 个 Release、{pushed_assets} 个二进制附件",
            )


# ==================== GitHub Upload Desensitization Engine ====================

SAFE_DOC_IPS = {
    "0.0.0.0", "127.0.0.1", "255.255.255.0", "255.255.255.255",
    "192.168.0.1", "192.168.1.1", "192.168.1.10", "192.168.1.20",
    "192.168.1.50", "192.168.1.100", "10.0.0.1", "172.16.0.1",
}

TEXT_SCAN_SKIP_EXTS = {
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".ico", ".bmp", ".pdf",
    ".zip", ".tar", ".gz", ".7z", ".rar", ".xz", ".exe", ".dll", ".so",
    ".dylib", ".apk", ".aab", ".jar", ".war", ".class", ".pyc", ".pyo",
    ".woff", ".woff2", ".ttf", ".otf", ".eot", ".mp3", ".mp4", ".wav",
    ".ogg", ".webm", ".db", ".sqlite", ".sqlite3", ".bin", ".dat",
}

SENSITIVE_FILE_GLOBS = [
    ".env",
    ".env.*",
    "*.pem",
    "*.key",
    "*.pfx",
    "*.p12",
    "id_rsa",
    "id_rsa.*",
    "id_ed25519",
    "id_ed25519.*",
    "*credentials*.json",
]

SAFE_TEMPLATE_FILENAMES = {
    ".env.example",
    ".env.sample",
    ".env.template",
    ".env.dist",
}

_RE_PRIVATE_KEY_BLOCK = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"
)
_RE_GH_TOKEN = re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b|\bgithub_pat_[A-Za-z0-9_]{20,}\b")
_RE_SK_TOKEN = re.compile(r"\bsk-(?:proj-|ant-)?[A-Za-z0-9_\-]{20,}\b")
_RE_AWS_KEY = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")
_RE_FEISHU_HOOK = re.compile(r"(https://open\.feishu\.cn/open-apis/bot/v2/hook/)[A-Za-z0-9\-]{12,}")
_RE_DING_HOOK = re.compile(r"(https://oapi\.dingtalk\.com/robot/send\?access_token=)[A-Za-z0-9]{16,}")
_RE_URL_AUTH = re.compile(r"(https?://[^/\s:@\"'<>]+:)([^@\s/\"'$<>{}]{4,})(@)")
_RE_PRIVATE_IPV4 = re.compile(
    r"(?<![\d.])((?:10\.\d{1,3}\.\d{1,3}\.\d{1,3})|(?:192\.168\.\d{1,3}\.\d{1,3})|(?:172\.(?:1[6-9]|2\d|3[0-1])\.\d{1,3}\.\d{1,3}))(?![\d.])"
)
_RE_WIN_USER_PATH = re.compile(
    r"([A-Za-z]:(?:\\\\|\\|/)[Uu]sers(?:\\\\|\\|/))(?!Public\b|Default\b|USER\b|<)[A-Za-z0-9._\-]+"
)
_RE_UNIX_USER_PATH = re.compile(
    r"(/(?:home|Users)/)(?!ubuntu\b|user\b|admin\b|app\b|git\b|runner\b|root\b|<)[A-Za-z0-9._\-]+"
)
_RE_PERSONAL_EMAIL = re.compile(
    r"\b[A-Za-z0-9._%+\-]+@(?:gmail\.com|qq\.com|163\.com|126\.com|foxmail\.com|outlook\.com|hotmail\.com|icloud\.com)\b",
    re.I,
)


def is_sensitive_credential_file(rel_posix_path: str) -> bool:
    name = rel_posix_path.rsplit("/", 1)[-1].lower()
    if name in SAFE_TEMPLATE_FILENAMES:
        return False
    for pat in SENSITIVE_FILE_GLOBS:
        if fnmatch.fnmatch(name, pat.lower()):
            return True
    return False


def _extract_runtime_private_hosts(cfg: dict[str, Any]) -> list[tuple[str, str]]:
    pairs: list[tuple[str, str]] = []
    for url_val, repl in [
        (GITEA_PUBLIC_URL, "YOUR_SERVER_IP"),
        (PORTAL_PUBLIC_URL, "YOUR_SERVER_IP"),
        (str(cfg.get("llm_base_url") or ""), "YOUR_LLM_HOST"),
    ]:
        try:
            host = urllib.parse.urlparse(url_val).hostname or ""
            if host and host not in ("localhost", "127.0.0.1", "api.openai.com") and _RE_PRIVATE_IPV4.fullmatch(host):
                pairs.append((host, repl))
        except Exception:
            pass
    return pairs


def sanitize_text_for_github(text: str, cfg: dict[str, Any], is_metadata: bool = False) -> tuple[str, int]:
    if not text or not cfg.get("gh_sanitize_enabled", True):
        return text, 0

    out = text
    hits = 0

    # 1. Exact runtime credentials (always scrub if present)
    gt_tok = get_gitea_token()
    for raw_sec in [
        GITEA_ADMIN_PASS,
        gt_tok,
        str(cfg.get("github_token") or "").strip(),
        str(cfg.get("llm_api_key") or "").strip(),
    ]:
        if raw_sec and len(raw_sec) >= 6 and raw_sec not in ("change_me", "change_me_admin_password", "your_llm_api_key_here"):
            if raw_sec in out:
                cnt = out.count(raw_sec)
                out = out.replace(raw_sec, "<REDACTED_SECRET>")
                hits += cnt

    # 2. User-configured custom sensitive words ("word=>replacement" or "word")
    raw_custom = str(cfg.get("gh_sanitize_custom_words") or "").strip()
    if raw_custom:
        for item in re.split(r"[\r\n,;]+", raw_custom):
            rule = item.strip()
            if not rule:
                continue
            if "=>" in rule:
                src, dst = rule.split("=>", 1)
                src, dst = src.strip(), dst.strip() or "<REDACTED>"
            else:
                src, dst = rule, "<REDACTED>"
            if len(src) >= 2 and src in out:
                hits += out.count(src)
                out = out.replace(src, dst)

    # 3. Standard API Keys, Tokens, Private Keys & URL-embedded passwords
    if cfg.get("gh_sanitize_redact_secrets", True):
        for rx, repl in [
            (_RE_PRIVATE_KEY_BLOCK, "<REDACTED_PRIVATE_KEY>"),
            (_RE_GH_TOKEN, "<REDACTED_GITHUB_TOKEN>"),
            (_RE_SK_TOKEN, "<REDACTED_API_KEY>"),
            (_RE_AWS_KEY, "<REDACTED_AWS_KEY>"),
            (_RE_FEISHU_HOOK, r"\1<REDACTED_WEBHOOK>"),
            (_RE_DING_HOOK, r"\1<REDACTED_TOKEN>"),
            (_RE_URL_AUTH, r"\1<REDACTED_PASS>\3"),
        ]:
            out, n = rx.subn(repl, out)
            hits += n

    # 4. Internal LAN IPs & Local User Filesystem Paths
    if cfg.get("gh_sanitize_redact_ips_paths", True):
        if is_metadata:
            # Strip parenthesized local sync path notes completely in GitHub repo descriptions
            out_meta, n_meta = re.subn(r"\s*\([A-Za-z]:\\[^)]+\)", "", out)
            if n_meta:
                out = out_meta
                hits += n_meta

        for host_ip, repl_ip in _extract_runtime_private_hosts(cfg):
            if host_ip in out:
                hits += out.count(host_ip)
                out = out.replace(host_ip, "192.168.1.100" if not is_metadata else repl_ip)

        def _replace_priv_ip(m: re.Match) -> str:
            nonlocal hits
            ip = m.group(1)
            if ip in SAFE_DOC_IPS:
                return ip
            parts = [int(p) for p in ip.split(".")]
            if any(p > 255 for p in parts):
                return ip
            hits += 1
            return "<LAN_IP>" if is_metadata else "192.168.1.100"

        out = _RE_PRIVATE_IPV4.sub(_replace_priv_ip, out)
        out, n_w = _RE_WIN_USER_PATH.subn(r"\1USER", out)
        out, n_u = _RE_UNIX_USER_PATH.subn(r"\1user", out)
        hits += n_w + n_u

    # 5. Personal Email Redaction
    if cfg.get("gh_sanitize_noreply_email", True):
        gh_login = str(cfg.get("gh_user_login") or "user").strip() or "user"
        noreply_addr = f"{gh_login}@users.noreply.github.com"
        out, n_em = _RE_PERSONAL_EMAIL.subn(noreply_addr, out)
        hits += n_em

    return out, hits


def get_gh_sync_state(project_id: int) -> dict[str, tuple[str, str]]:
    conn = get_conn()
    try:
        rows = conn.execute(
            "SELECT branch, gt_sha, gh_sha FROM gh_sync_state WHERE project_id = ?",
            (project_id,),
        ).fetchall()
        return {r["branch"]: (r["gt_sha"], r["gh_sha"]) for r in rows}
    finally:
        conn.close()


def record_gh_sync_state(project_id: int, branch: str, gt_sha: str, gh_sha: str):
    with DB_LOCK:
        conn = get_conn()
        try:
            conn.execute(
                """
                INSERT INTO gh_sync_state(project_id, branch, gt_sha, gh_sha, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(project_id, branch) DO UPDATE SET
                    gt_sha = excluded.gt_sha,
                    gh_sha = excluded.gh_sha,
                    updated_at = excluded.updated_at
                """,
                (project_id, branch, gt_sha, gh_sha, now_str()),
            )
            conn.commit()
        finally:
            conn.close()


def _sync_git_bidirectional_blocking(
    project_id: int,
    gitea_owner: str,
    gitea_repo: str,
    gh_owner: str,
    gh_repo: str,
    gh_tok: str,
    cfg: dict[str, Any],
    force_resanitize: bool = False,
) -> dict[str, Any]:
    parsed_gt = urllib.parse.urlparse(GITEA_INTERNAL_URL)
    gt_tok = get_gitea_token()
    if gt_tok:
        gt_auth = f"{ urllib.parse.quote(GITEA_ADMIN_USER, safe='') }:{ urllib.parse.quote(gt_tok, safe='') }"
    else:
        gt_auth = f"{ urllib.parse.quote(GITEA_ADMIN_USER, safe='') }:{ urllib.parse.quote(GITEA_ADMIN_PASS, safe='') }"

    gitea_git_url = f"{parsed_gt.scheme}://{gt_auth}@{parsed_gt.netloc}/{gitea_owner}/{gitea_repo}.git"
    github_git_url = f"https://x-access-token:{urllib.parse.quote(gh_tok.strip(), safe='')}@github.com/{gh_owner}/{gh_repo}.git"

    work_dir = Path(tempfile.mkdtemp(prefix=f"bidir_{gitea_repo}_", dir=str(GIT_SYNC_DIR)))
    env = os.environ.copy()
    env["GIT_TERMINAL_PROMPT"] = "0"

    def git(args: list[str]) -> tuple[int, str, str]:
        p = subprocess.run(
            ["git"] + args,
            cwd=str(work_dir),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        return p.returncode, p.stdout.strip(), p.stderr.strip()

    def sanitize_err(err: str) -> str:
        if gh_tok.strip():
            err = err.replace(gh_tok.strip(), "***")
        if gt_tok:
            err = err.replace(gt_tok, "***")
        if GITEA_ADMIN_PASS:
            err = err.replace(GITEA_ADMIN_PASS, "***")
        return err

    summary = {
        "pushed_to_github": 0,
        "pulled_to_gitea": 0,
        "merged": 0,
        "tags_synced": 0,
        "sanitized_files": 0,
        "stripped_files": 0,
        "warnings": [],
    }

    sanitize_on = bool(cfg.get("gh_sanitize_enabled", True))
    strip_env_on = sanitize_on and bool(cfg.get("gh_sanitize_strip_env_files", True))
    noreply_on = sanitize_on and bool(cfg.get("gh_sanitize_noreply_email", True))
    gh_author_name = gh_owner or GITEA_ADMIN_USER
    gh_author_email = (
        f"{gh_author_name}@users.noreply.github.com"
        if noreply_on
        else f"{gh_author_name}@gitvault.local"
    )
    state_map = get_gh_sync_state(project_id)

    try:
        git(["init"])
        git(["config", "user.name", gh_author_name])
        git(["config", "user.email", gh_author_email])
        git(["remote", "add", "gitea", gitea_git_url])
        git(["remote", "add", "github", github_git_url])

        c_gt, _, err_gt = git(["fetch", "gitea", "--prune"])
        if c_gt != 0 and "empty repository" not in err_gt.lower():
            raise RuntimeError(f"拉取本地 Gitea 失败: {sanitize_err(err_gt)}")

        c_gh, _, err_gh = git(["fetch", "github", "--prune"])
        if c_gh != 0 and "empty repository" not in err_gh.lower():
            raise RuntimeError(f"连接 GitHub 仓库失败: {sanitize_err(err_gh)}")

        def list_remote_branches(remote_name: str) -> dict[str, str]:
            _, out, _ = git(["for-each-ref", "--format=%(refname:short) %(objectname)", f"refs/remotes/{remote_name}/"])
            res = {}
            prefix = f"{remote_name}/"
            for line in out.splitlines():
                parts = line.strip().split()
                if len(parts) == 2 and parts[0].startswith(prefix):
                    bname = parts[0][len(prefix):]
                    if bname != "HEAD" and not bname.startswith("github-diverged-"):
                        res[bname] = parts[1]
            return res

        def push_branch_desensitized(b: str, sha_gt: str, sha_gh: Optional[str], clean_orphan: bool) -> bool:
            if not sanitize_on and not clean_orphan:
                rc, _, er = git(["push", "github", f"refs/remotes/gitea/{b}:refs/heads/{b}"])
                if rc == 0:
                    record_gh_sync_state(project_id, b, sha_gt, sha_gt)
                    summary["pushed_to_github"] += 1
                    return True
                summary["warnings"].append(f"分支 {b} 推送到 GitHub 失败: {sanitize_err(er)[:180]}")
                return False

            # Checkout Gitea branch files into working tree, sanitize in-place, and commit cleanly
            git(["checkout", "--detach", "-f", f"refs/remotes/gitea/{b}"])
            _, tracked_out, _ = git(["-c", "core.quotepath=false", "ls-files", "-z"])
            tracked_files = [ln for ln in tracked_out.split("\0") if ln]

            branch_stripped = 0
            branch_sanitized = 0
            for rel_path in tracked_files:
                fpath = work_dir / rel_path
                if strip_env_on and is_sensitive_credential_file(rel_path):
                    git(["rm", "-f", "--ignore-unmatch", rel_path])
                    branch_stripped += 1
                    continue
                if not fpath.is_file() or fpath.is_symlink():
                    continue
                if fpath.suffix.lower() in TEXT_SCAN_SKIP_EXTS or fpath.stat().st_size > 2 * 1024 * 1024:
                    continue
                try:
                    raw_bytes = fpath.read_bytes()
                    if b"\x00" in raw_bytes[:4096]:
                        continue
                    raw_txt = raw_bytes.decode("utf-8")
                except UnicodeDecodeError:
                    continue
                clean_txt, red_hits = sanitize_text_for_github(raw_txt, cfg, is_metadata=False)
                if red_hits > 0 and clean_txt != raw_txt:
                    fpath.write_text(clean_txt, encoding="utf-8")
                    branch_sanitized += 1

            # Check commit author privacy on Gitea HEAD
            _, author_mail, _ = git(["log", "-1", "--format=%ae", sha_gt])
            needs_author_scrub = noreply_on and ("@" in author_mail) and ("noreply" not in author_mail.lower()) and (not author_mail.endswith("@gitvault.local"))

            # If nothing needed desensitizing and history does not need orphan scrub, try clean fast-forward if possible
            if branch_stripped == 0 and branch_sanitized == 0 and not needs_author_scrub and not clean_orphan:
                if not sha_gh or git(["merge-base", "--is-ancestor", sha_gh, sha_gt])[0] == 0:
                    rc, _, er = git(["push", "github", f"refs/remotes/gitea/{b}:refs/heads/{b}"])
                    if rc == 0:
                        record_gh_sync_state(project_id, b, sha_gt, sha_gt)
                        summary["pushed_to_github"] += 1
                        return True

            # Build clean desensitized tree & commit (orphan if clean_orphan or initial push so zero historical leaks reach GitHub!)
            git(["add", "-A"])
            _, tree_sha, _ = git(["write-tree"])
            _, orig_subj, _ = git(["log", "-1", "--format=%s", sha_gt])
            clean_subj, _ = sanitize_text_for_github(orig_subj or f"chore: sync {gitea_repo}", cfg, is_metadata=True)

            commit_args = ["commit-tree", tree_sha, "-m", clean_subj or "chore: sync desensitized snapshot"]
            if sha_gh and not clean_orphan:
                commit_args = ["commit-tree", tree_sha, "-p", sha_gh, "-m", clean_subj or "chore: sync desensitized snapshot"]

            commit_env = env.copy()
            commit_env["GIT_AUTHOR_NAME"] = gh_author_name
            commit_env["GIT_AUTHOR_EMAIL"] = gh_author_email
            commit_env["GIT_COMMITTER_NAME"] = gh_author_name
            commit_env["GIT_COMMITTER_EMAIL"] = gh_author_email
            p_ct = subprocess.run(
                ["git"] + commit_args,
                cwd=str(work_dir),
                env=commit_env,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            if p_ct.returncode != 0:
                summary["warnings"].append(f"分支 {b} 构建脱敏提交失败: {sanitize_err(p_ct.stderr)[:150]}")
                return False
            new_gh_sha = p_ct.stdout.strip()

            push_flags = ["push", "--force", "github", f"{new_gh_sha}:refs/heads/{b}"] if (clean_orphan or not sha_gh) else ["push", "github", f"{new_gh_sha}:refs/heads/{b}"]
            rc, _, er = git(push_flags)
            if rc != 0 and not clean_orphan:
                rc, _, er = git(["push", "--force", "github", f"{new_gh_sha}:refs/heads/{b}"])
            if rc == 0:
                record_gh_sync_state(project_id, b, sha_gt, new_gh_sha)
                summary["pushed_to_github"] += 1
                summary["sanitized_files"] += branch_sanitized
                summary["stripped_files"] += branch_stripped
                return True
            summary["warnings"].append(f"分支 {b} 脱敏推送到 GitHub 失败: {sanitize_err(er)[:180]}")
            return False

        gt_branches = list_remote_branches("gitea")
        gh_branches = list_remote_branches("github")
        all_branches = sorted(set(gt_branches.keys()) | set(gh_branches.keys()))

        for b in all_branches:
            sha_gt = gt_branches.get(b)
            sha_gh = gh_branches.get(b)
            rec_gt, rec_gh = state_map.get(b, ("", ""))

            if force_resanitize and sha_gt:
                push_branch_desensitized(b, sha_gt, sha_gh, clean_orphan=True)
                continue

            if sha_gh and not sha_gt:
                if cfg.get("gh_pull_own_repos", True):
                    rc, _, er = git(["push", "gitea", f"refs/remotes/github/{b}:refs/heads/{b}"])
                    if rc == 0:
                        record_gh_sync_state(project_id, b, sha_gh, sha_gh)
                        summary["pulled_to_gitea"] += 1
                    else:
                        summary["warnings"].append(f"分支 {b} 拉取到本地失败: {sanitize_err(er)[:150]}")
            elif sha_gt and not sha_gh:
                if cfg.get("gh_push_local_repos", True):
                    push_branch_desensitized(b, sha_gt, None, clean_orphan=True)
            elif sha_gt and sha_gh:
                if sha_gt == sha_gh:
                    if rec_gt != sha_gt or rec_gh != sha_gh:
                        record_gh_sync_state(project_id, b, sha_gt, sha_gh)
                    continue
                if rec_gt == sha_gt and rec_gh == sha_gh:
                    # Already synchronized via desensitized mapping!
                    continue

                gt_anc, _, _ = git(["merge-base", "--is-ancestor", sha_gt, sha_gh])
                gh_anc, _, _ = git(["merge-base", "--is-ancestor", sha_gh, sha_gt])

                # Did only GitHub advance since last recorded sync?
                if (rec_gh and sha_gh != rec_gh and sha_gt == rec_gt) or gt_anc == 0:
                    if cfg.get("gh_pull_own_repos", True):
                        rc, _, er = git(["push", "--force", "gitea", f"refs/remotes/github/{b}:refs/heads/{b}"])
                        if rc == 0:
                            record_gh_sync_state(project_id, b, sha_gh, sha_gh)
                            summary["pulled_to_gitea"] += 1
                        else:
                            summary["warnings"].append(f"更新本地分支 {b} 失败: {sanitize_err(er)[:150]}")
                elif (rec_gt and sha_gt != rec_gt and sha_gh == rec_gh) or gh_anc == 0:
                    if cfg.get("gh_push_local_repos", True):
                        push_branch_desensitized(b, sha_gt, sha_gh, clean_orphan=False)
                else:
                    git(["checkout", "-B", b, f"refs/remotes/gitea/{b}"])
                    m_code, _, _ = git(["merge", "--no-edit", f"refs/remotes/github/{b}"])
                    if m_code == 0:
                        _, merged_gt_sha, _ = git(["rev-parse", "HEAD"])
                        p1, _, er1 = git(["push", "gitea", f"HEAD:refs/heads/{b}"])
                        if p1 == 0 and cfg.get("gh_push_local_repos", True):
                            git(["fetch", "gitea", "--prune"])
                            if push_branch_desensitized(b, merged_gt_sha, sha_gh, clean_orphan=False):
                                summary["merged"] += 1
                        elif p1 != 0:
                            summary["warnings"].append(f"合并写回本地提示: {sanitize_err(er1)[:160]}")
                    else:
                        git(["merge", "--abort"])
                        backup_branch = f"github-diverged-{datetime.now().strftime('%Y%m%d-%H%M')}"
                        git(["push", "gitea", f"refs/remotes/github/{b}:refs/heads/{backup_branch}"])
                        summary["warnings"].append(
                            f"分支 {b} 本地与云端存在冲突修改，已将云端版本安全备份至本地分支 {backup_branch}"
                        )

        def remote_tags(remote_name: str) -> set[str]:
            _, out, _ = git(["ls-remote", "--tags", "--refs", remote_name])
            tags = set()
            for ln in out.splitlines():
                parts = ln.strip().split()
                if len(parts) == 2 and parts[1].startswith("refs/tags/"):
                    tags.add(parts[1][len("refs/tags/"):])
            return tags

        gt_tags = remote_tags("gitea")
        gh_tags = remote_tags("github")

        missing_in_gt = (gh_tags - gt_tags) if cfg.get("gh_pull_own_repos", True) else set()
        if missing_in_gt and not force_resanitize:
            git(["fetch", "github", "--tags", "--force"])
            for t in missing_in_gt:
                if git(["push", "gitea", f"refs/tags/{t}:refs/tags/{t}"])[0] == 0:
                    summary["tags_synced"] += 1

        tags_to_push_gh = gt_tags if force_resanitize else (gt_tags - gh_tags)
        if tags_to_push_gh and cfg.get("gh_push_local_repos", True):
            git(["fetch", "gitea", "--tags", "--force"])
            git(["fetch", "github", "--prune"])
            latest_gh_branches = list_remote_branches("github")
            default_gh_sha = (
                latest_gh_branches.get("main")
                or latest_gh_branches.get("master")
                or (next(iter(latest_gh_branches.values())) if latest_gh_branches else "")
            )
            for t in tags_to_push_gh:
                if sanitize_on or force_resanitize:
                    # Only push raw tag object if its commit is already part of sanitized GitHub branch history
                    is_clean_anc = any(
                        git(["merge-base", "--is-ancestor", f"refs/tags/{t}^{{commit}}", gh_b_sha])[0] == 0
                        for gh_b_sha in latest_gh_branches.values()
                    )
                    if is_clean_anc:
                        p_rc = git(["push", "--force", "github", f"refs/tags/{t}:refs/tags/{t}"])[0]
                    elif default_gh_sha:
                        p_rc = git(["push", "--force", "github", f"{default_gh_sha}:refs/tags/{t}"])[0]
                    else:
                        p_rc = 1
                else:
                    p_rc = git(["push", "github", f"refs/tags/{t}:refs/tags/{t}"])[0]
                if p_rc == 0:
                    summary["tags_synced"] += 1

        return summary
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


def build_effective_gh_cfg(cfg: dict[str, Any], is_private: bool) -> dict[str, Any]:
    eff = dict(cfg)
    if not is_private:
        # Mandatory policy: ALL Public repositories MUST enforce full desensitization unconditionally!
        eff["gh_sanitize_enabled"] = True
        eff["gh_sanitize_strip_env_files"] = True
        eff["gh_sanitize_redact_secrets"] = True
        eff["gh_sanitize_redact_ips_paths"] = True
        eff["gh_sanitize_noreply_email"] = True
    return eff


async def ensure_personal_tag_and_release(
    project_id: int,
    proj: dict[str, Any],
    gh_owner: str,
    gh_repo: str,
    gh_tok: str,
    eff_cfg: dict[str, Any],
):
    """Ensure uploaded personal repos always have at least one semantic Tag and a complete Release with deliverable zip asset."""
    gitea_owner = proj["gitea_owner"]
    gitea_repo = proj["gitea_repo"]
    title = proj["title"]

    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
        r_repo = await client.get(
            f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}",
            headers=gitea_headers(),
        )
        if r_repo.status_code != 200:
            return
        repo_info = r_repo.json()
        if repo_info.get("empty"):
            return
        default_branch = repo_info.get("default_branch") or "main"

        # 1. Check Gitea Tags; create v1.0.0 if none exists
        r_tags = await client.get(
            f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/tags?limit=20",
            headers=gitea_headers(),
        )
        tags = r_tags.json() if (r_tags.status_code == 200 and isinstance(r_tags.json(), list)) else []
        if not tags:
            r_ct = await client.post(
                f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/tags",
                headers=gitea_headers(),
                json={"tag_name": "v1.0.0", "target": default_branch, "message": f"Initial release v1.0.0 of {title}"},
            )
            if r_ct.status_code in (200, 201):
                tag_name = "v1.0.0"
                add_log(project_id, title, "success", "已按上传规范自动创建初始语义化版本标签 v1.0.0")
                await asyncio.sleep(1.5)
            else:
                return
        else:
            tag_name = tags[0].get("name") or "v1.0.0"

        # Ensure GitHub also has this tag pointing to GitHub's sanitized default branch HEAD
        r_gh_branch = await gh_api_request(
            client,
            "GET",
            f"https://api.github.com/repos/{gh_owner}/{gh_repo}/branches/{default_branch}",
            token=gh_tok,
        )
        if r_gh_branch.status_code == 200:
            gh_head_sha = (r_gh_branch.json().get("commit") or {}).get("sha") or ""
            if gh_head_sha:
                r_gh_ref = await gh_api_request(
                    client,
                    "GET",
                    f"https://api.github.com/repos/{gh_owner}/{gh_repo}/git/ref/tags/{tag_name}",
                    token=gh_tok,
                )
                if r_gh_ref.status_code == 404:
                    await gh_api_request(
                        client,
                        "POST",
                        f"https://api.github.com/repos/{gh_owner}/{gh_repo}/git/refs",
                        token=gh_tok,
                        json={"ref": f"refs/tags/{tag_name}", "sha": gh_head_sha},
                    )

        # 2. Check Gitea Releases; create formal Release + clean deliverable .zip asset if missing
        r_rels = await client.get(
            f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/releases?limit=20",
            headers=gitea_headers(),
        )
        rels = [x for x in (r_rels.json() if r_rels.status_code == 200 and isinstance(r_rels.json(), list) else []) if not x.get("draft")]
        if rels:
            return

        raw_summary = proj.get("ai_summary") or proj.get("description") or f"{title} 正式发行版本。"
        clean_summary, _ = sanitize_text_for_github(raw_summary, eff_cfg, is_metadata=True)
        asset_filename = f"{gitea_repo}-{tag_name}-release.zip"
        rel_body = (
            f"## {title} ({tag_name})\n\n"
            f"{clean_summary}\n\n"
            f"### 发行说明与交付物\n"
            f"- **版本标签**：`{tag_name}`\n"
            f"- **发行附件**：`{asset_filename}`（已脱敏完整可部署工程发行包）\n"
        )

        r_new_rel = await client.post(
            f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/releases",
            headers=gitea_headers(),
            json={
                "tag_name": tag_name,
                "target_commitish": default_branch,
                "name": f"{title} {tag_name}",
                "body": rel_body,
                "draft": False,
                "prerelease": False,
            },
        )
        if r_new_rel.status_code not in (200, 201):
            return
        gt_rel_id = r_new_rel.json().get("id")

        # Download GitHub's already-desensitized zipball for default_branch so the attached .zip is 100% sanitized!
        tmp_fd, tmp_zip_str = tempfile.mkstemp(prefix="gv_relzip_", suffix=".zip", dir=str(TMP_DIR))
        os.close(tmp_fd)
        tmp_zip = Path(tmp_zip_str)
        try:
            r_zip = await gh_api_request(
                client,
                "GET",
                f"https://api.github.com/repos/{gh_owner}/{gh_repo}/zipball/{default_branch}",
                token=gh_tok,
            )
            if r_zip.status_code == 200 and r_zip.content:
                tmp_zip.write_bytes(r_zip.content)
                with open(tmp_zip, "rb") as fz:
                    await client.post(
                        f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/releases/{gt_rel_id}/assets?name={urllib.parse.quote(asset_filename)}",
                        headers=gitea_headers(),
                        files={"attachment": (asset_filename, fz, "application/zip")},
                    )
                add_log(project_id, title, "success", f"已自动生成完整 Release ({tag_name}) 及脱敏发行包 {asset_filename}")
        finally:
            tmp_zip.unlink(missing_ok=True)


async def run_sync_for_project(project_id: int, force_ai: bool = False, force_resanitize: bool = False):
    conn = get_conn()
    row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
    conn.close()
    if not row:
        return

    proj = dict(row)
    title = proj["title"]
    cfg = get_settings()

    update_project_fields(project_id, sync_status="syncing", sync_step="正在准备同步...", last_error="")

    try:
        # ==============================================================
        # PERSONAL PROJECT (Local + Bidirectional Personal GitHub Sync!)
        # ==============================================================
        if proj["kind"] == "personal":
            eff_cfg = build_effective_gh_cfg(cfg, bool(proj["is_private"]))
            gh_tok = eff_cfg.get("github_token", "").strip()
            gh_login = eff_cfg.get("gh_user_login", "").strip()
            bidir_on = bool(eff_cfg.get("gh_bidir_enabled", True)) and bool(proj.get("gh_sync", 1))
            gh_owner = proj["gh_owner"] or gh_login
            gh_repo = proj["gh_repo"] or proj["gitea_repo"]
            source_url = proj["source_url"]
            gh_synced_at = proj.get("gh_synced_at") or ""
            bidir_warnings: list[str] = []

            if gh_tok and gh_login and bidir_on:
                async with httpx.AsyncClient(timeout=30, follow_redirects=True) as gh_client:
                    r_check = await gh_api_request(
                        gh_client,
                        "GET",
                        f"https://api.github.com/repos/{gh_owner}/{gh_repo}",
                        token=gh_tok,
                    )
                    repo_ready_on_gh = (r_check.status_code == 200)

                    if r_check.status_code == 404 and eff_cfg.get("gh_push_local_repos", True):
                        clean_gh_desc, _ = sanitize_text_for_github(
                            proj["description"] or proj["title"], eff_cfg, is_metadata=True
                        )
                        update_project_fields(
                            project_id,
                            sync_step=f"正在个人 GitHub 自动创建{'私有' if proj['is_private'] else '公开'}仓库 {gh_login}/{gh_repo}...",
                        )
                        r_create = await gh_api_request(
                            gh_client,
                            "POST",
                            "https://api.github.com/user/repos",
                            token=gh_tok,
                            json={
                                "name": gh_repo,
                                "description": (clean_gh_desc or proj["title"])[:250],
                                "private": bool(proj["is_private"]),
                                "auto_init": False,
                            },
                        )
                        if r_create.status_code in (200, 201):
                            created_data = r_create.json()
                            gh_owner = created_data["owner"]["login"]
                            gh_repo = created_data["name"]
                            source_url = created_data["html_url"]
                            repo_ready_on_gh = True
                            add_log(
                                project_id,
                                title,
                                "success",
                                f"已在个人 GitHub 创建{'私有' if proj['is_private'] else '公开'}仓库 {gh_owner}/{gh_repo}（描述已脱敏）",
                            )
                        else:
                            bidir_warnings.append(f"GitHub 建仓失败 ({r_create.status_code}): {r_create.text[:160]}")

                    elif repo_ready_on_gh:
                        gh_data = r_check.json()
                        gh_owner = gh_data["owner"]["login"]
                        gh_repo = gh_data["name"]
                        source_url = gh_data["html_url"]
                        cur_gh_desc = gh_data.get("description") or ""
                        if eff_cfg.get("gh_sanitize_enabled", True) and cur_gh_desc:
                            fixed_desc, desc_hits = sanitize_text_for_github(cur_gh_desc, eff_cfg, is_metadata=True)
                            if desc_hits > 0 and fixed_desc != cur_gh_desc:
                                await gh_api_request(
                                    gh_client,
                                    "PATCH",
                                    f"https://api.github.com/repos/{gh_owner}/{gh_repo}",
                                    token=gh_tok,
                                    json={"description": fixed_desc[:250]},
                                )
                                add_log(project_id, title, "info", "已自动清理 GitHub 远端仓库描述中的敏感路径/内网信息")

                if repo_ready_on_gh:
                    update_project_fields(
                        project_id,
                        gh_owner=gh_owner,
                        gh_repo=gh_repo,
                        source_url=source_url,
                        sync_step=f"正在执行本地 ↔ GitHub ({gh_owner}/{gh_repo}) 脱敏双向同步...",
                    )
                    git_res = await asyncio.to_thread(
                        _sync_git_bidirectional_blocking,
                        project_id,
                        proj["gitea_owner"],
                        proj["gitea_repo"],
                        gh_owner,
                        gh_repo,
                        gh_tok,
                        eff_cfg,
                        force_resanitize,
                    )
                    bidir_warnings.extend(git_res.get("warnings") or [])
                    if any(git_res[k] > 0 for k in ("pushed_to_github", "pulled_to_gitea", "merged", "tags_synced")):
                        san_note = ""
                        if git_res.get("sanitized_files") or git_res.get("stripped_files"):
                            san_note = f"（已自动脱敏 {git_res.get('sanitized_files', 0)} 个文件、剔除 {git_res.get('stripped_files', 0)} 个敏感凭据文件）"
                        add_log(
                            project_id,
                            title,
                            "success",
                            f"Git 同步完成：推云端 {git_res['pushed_to_github']} 分支 · 拉本地 {git_res['pulled_to_gitea']} 分支 · Tag {git_res['tags_synced']} 个{san_note}",
                        )

                    # Mandatory Upload Policy: Ensure uploaded personal projects have complete semantic Tag + Release!
                    if (
                        eff_cfg.get("gh_auto_ensure_release", True)
                        and eff_cfg.get("gh_push_local_repos", True)
                        and (bool(proj.get("local_path")) or git_res.get("pushed_to_github", 0) > 0 or force_resanitize)
                    ):
                        await ensure_personal_tag_and_release(
                            project_id=project_id,
                            proj=proj,
                            gh_owner=gh_owner,
                            gh_repo=gh_repo,
                            gh_tok=gh_tok,
                            eff_cfg=eff_cfg,
                        )

                    if eff_cfg.get("gh_sync_releases", True):
                        await sync_github_releases_to_gitea(
                            project_id=project_id,
                            project_title=title,
                            gh_owner=gh_owner,
                            gh_repo=gh_repo,
                            gitea_owner=proj["gitea_owner"],
                            gitea_repo=proj["gitea_repo"],
                            cfg=eff_cfg,
                            add_origin_header=False,
                        )
                        await sync_gitea_releases_to_github(
                            project_id=project_id,
                            project_title=title,
                            gitea_owner=proj["gitea_owner"],
                            gitea_repo=proj["gitea_repo"],
                            gh_owner=gh_owner,
                            gh_repo=gh_repo,
                            gh_tok=gh_tok,
                            cfg=eff_cfg,
                        )

                    gh_synced_at = now_str()

            async with httpx.AsyncClient(timeout=60) as gt_client:
                readme_text, tags_count, primary_lang = await fetch_gitea_readme_and_stats(
                    gt_client, proj["gitea_owner"], proj["gitea_repo"]
                )
                r_repo = await gt_client.get(
                    f"{GITEA_INTERNAL_URL}/api/v1/repos/{proj['gitea_owner']}/{proj['gitea_repo']}",
                    headers=gitea_headers(),
                )
                desc = proj["description"]
                updated_at = proj["upstream_updated_at"]
                if r_repo.status_code == 200:
                    rdata = r_repo.json()
                    desc = desc or rdata.get("description") or ""
                    updated_at = rdata.get("updated_at") or updated_at

                latest_tag, total_rels, total_assets, total_bytes = await count_gitea_releases_and_assets(
                    gt_client, proj["gitea_owner"], proj["gitea_repo"]
                )

                existing_tags = json.loads(proj["tags_json"] or "[]")
                ai_sum = proj["ai_summary"]
                cat = proj["category"]
                if (force_ai or not ai_sum) and (readme_text or desc):
                    update_project_fields(project_id, sync_step="正在生成 AI 项目记忆摘要...")
                    ai_res = await generate_ai_summary(
                        title=title,
                        description=desc,
                        language=primary_lang or proj["language"],
                        topics=existing_tags,
                        readme_text=readme_text,
                        is_personal=True,
                    )
                    ai_sum = ai_res["summary"] or ai_sum
                    if not cat or cat == "未分类":
                        cat = "个人项目"
                    merged_tags = list(dict.fromkeys(existing_tags + ai_res.get("tags", [])))[:10]
                else:
                    merged_tags = existing_tags
                    if not cat or cat == "未分类":
                        cat = "个人项目"

                warn_str = "; ".join(bidir_warnings)[:450]
                if warn_str:
                    add_log(project_id, title, "error", f"双向同步注意: {warn_str}")

                update_project_fields(
                    project_id,
                    source_url=source_url,
                    gh_owner=gh_owner if (gh_tok and gh_login and bidir_on and source_url) else proj["gh_owner"],
                    gh_repo=gh_repo if (gh_tok and gh_login and bidir_on and source_url) else proj["gh_repo"],
                    description=desc,
                    ai_summary=ai_sum,
                    category=cat,
                    tags_json=json.dumps(merged_tags, ensure_ascii=False),
                    language=primary_lang or proj["language"],
                    latest_release_tag=latest_tag,
                    releases_count=total_rels,
                    assets_count=total_assets,
                    assets_total_bytes=total_bytes,
                    tags_count=tags_count,
                    upstream_updated_at=updated_at,
                    gh_synced_at=gh_synced_at,
                    last_synced_at=now_str(),
                    sync_status="error" if warn_str else "ok",
                    sync_step="同步注意" if warn_str else "已就绪",
                    last_error=warn_str,
                )
            return

        # ==============================================================
        # GITHUB STARRED / COLLECTED THIRD-PARTY REPO FULL MIRROR
        # ==============================================================
        gh_owner = proj["gh_owner"]
        gh_repo = proj["gh_repo"]
        gitea_owner = proj["gitea_owner"]
        gitea_repo = proj["gitea_repo"]
        gh_tok = cfg.get("github_token", "")

        update_project_fields(project_id, sync_step="正在检查 GitHub 上游变更状态...")
        gh_meta: dict[str, Any] = {}
        readme_text = ""

        async with httpx.AsyncClient(timeout=30, follow_redirects=True) as gh_client:
            r_meta = await gh_api_request(
                gh_client,
                "GET",
                f"https://api.github.com/repos/{gh_owner}/{gh_repo}",
                token=gh_tok,
            )
            if r_meta.status_code == 200:
                gh_meta = r_meta.json()
            elif r_meta.status_code == 404:
                raise RuntimeError(f"GitHub 仓库不存在或为无权限私有库 ({gh_owner}/{gh_repo})")

            upstream_pushed = gh_meta.get("pushed_at") or gh_meta.get("updated_at") or ""

            # Smart Skip Check: save 85%+ quota if repo already cloned & nothing changed upstream!
            if (
                not force_ai
                and cfg.get("smart_skip_unchanged", True)
                and proj["last_synced_at"]
                and proj["ai_summary"]
                and upstream_pushed
                and upstream_pushed == proj["upstream_updated_at"]
            ):
                r_latest_rel = await gh_api_request(
                    gh_client,
                    "GET",
                    f"https://api.github.com/repos/{gh_owner}/{gh_repo}/releases?per_page=1",
                    token=gh_tok,
                )
                latest_up_tag = ""
                if r_latest_rel.status_code == 200 and isinstance(r_latest_rel.json(), list) and r_latest_rel.json():
                    latest_up_tag = r_latest_rel.json()[0].get("tag_name") or ""
                if latest_up_tag == (proj["latest_release_tag"] or ""):
                    update_project_fields(
                        project_id,
                        stars_count=int(gh_meta.get("stargazers_count") or proj["stars_count"] or 0),
                        forks_count=int(gh_meta.get("forks_count") or proj["forks_count"] or 0),
                        last_synced_at=now_str(),
                        sync_status="ok",
                        sync_step="上游无变更 (智能秒跳)",
                        last_error="",
                    )
                    add_log(project_id, title, "info", "智能增量预检：上游无新提交与新发版，已秒级跳过重复同步（节省 API 配额）")
                    return

            r_rd = await gh_api_request(
                gh_client,
                "GET",
                f"https://api.github.com/repos/{gh_owner}/{gh_repo}/readme",
                token=gh_tok,
            )
            if r_rd.status_code == 200:
                b64 = r_rd.json().get("content", "")
                if b64:
                    readme_text = base64.b64decode(b64).decode("utf-8", errors="replace")

        desc = gh_meta.get("description") or proj["description"] or ""
        stars_count = int(gh_meta.get("stargazers_count") or proj["stars_count"] or 0)
        forks_count = int(gh_meta.get("forks_count") or proj["forks_count"] or 0)
        language = gh_meta.get("language") or proj["language"] or ""
        license_name = (gh_meta.get("license") or {}).get("spdx_id") or proj["license_name"] or ""
        if license_name == "NOASSERTION":
            license_name = (gh_meta.get("license") or {}).get("name") or ""
        gh_topics = gh_meta.get("topics") or []
        upstream_updated_at = gh_meta.get("pushed_at") or gh_meta.get("updated_at") or proj["upstream_updated_at"] or ""

        clone_addr = f"https://github.com/{gh_owner}/{gh_repo}.git"
        stars_interval = max(1, int(cfg.get("stars_sync_interval_hours") or cfg.get("sync_interval_hours") or 24))
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(connect=30.0, read=7200.0, write=120.0, pool=30.0)
        ) as gt_client:
            r_check = await gt_client.get(
                f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}",
                headers=gitea_headers(),
            )
            if r_check.status_code != 200:
                update_project_fields(
                    project_id,
                    sync_step="正在全量克隆 Git 代码、分支与全部 Tag 到本地服务器...",
                )
                mig_payload: dict[str, Any] = {
                    "clone_addr": clone_addr,
                    "repo_owner": gitea_owner,
                    "repo_name": gitea_repo,
                    "mirror": True,
                    "service": "git",
                    "description": f"[GitHub 镜像: {gh_owner}/{gh_repo}] {desc}"[:250],
                    "mirror_interval": f"{stars_interval}h0m0s",
                }
                if gh_tok.strip():
                    mig_payload["auth_token"] = gh_tok.strip()
                r_mig = await gt_client.post(
                    f"{GITEA_INTERNAL_URL}/api/v1/repos/migrate",
                    headers=gitea_headers(),
                    json=mig_payload,
                )
                if r_mig.status_code not in (200, 201):
                    raise RuntimeError(f"Gitea 克隆镜像失败 ({r_mig.status_code}): {r_mig.text[:300]}")
                add_log(project_id, title, "success", f"已完成 {gh_owner}/{gh_repo} 代码与全部分支/Tag 初次克隆")
            else:
                update_project_fields(project_id, sync_step="正在触发 Git 增量拉取同步...")
                await gt_client.post(
                    f"{GITEA_INTERNAL_URL}/api/v1/repos/{gitea_owner}/{gitea_repo}/mirror-sync",
                    headers=gitea_headers(),
                )
                await asyncio.sleep(3)

            gt_readme, tags_count, gt_lang = await fetch_gitea_readme_and_stats(gt_client, gitea_owner, gitea_repo)
            if not readme_text:
                readme_text = gt_readme
            if not language:
                language = gt_lang

        latest_tag, rels_cnt, assets_cnt, assets_bytes = await sync_github_releases_to_gitea(
            project_id=project_id,
            project_title=title,
            gh_owner=gh_owner,
            gh_repo=gh_repo,
            gitea_owner=gitea_owner,
            gitea_repo=gitea_repo,
            cfg=cfg,
        )

        existing_tags = json.loads(proj["tags_json"] or "[]")
        merged_topics = list(dict.fromkeys(existing_tags + gh_topics))
        ai_sum = proj["ai_summary"]
        cat = proj["category"]

        if force_ai or not ai_sum or cat in ("", "未分类"):
            update_project_fields(project_id, sync_step="正在生成 AI 防遗忘摘要与分类标签...")
            ai_res = await generate_ai_summary(
                title=f"{gh_owner}/{gh_repo}",
                description=desc,
                language=language,
                topics=merged_topics,
                readme_text=readme_text,
                is_personal=False,
            )
            if force_ai or not ai_sum:
                ai_sum = ai_res.get("summary") or ai_sum
            if not cat or cat == "未分类":
                cat = ai_res.get("category") or "其他好物"
            merged_topics = list(dict.fromkeys(merged_topics + ai_res.get("tags", [])))

        clean_topics = [t for t in merged_topics if t][:12]

        update_project_fields(
            project_id,
            description=desc,
            ai_summary=ai_sum,
            category=cat or "其他好物",
            tags_json=json.dumps(clean_topics, ensure_ascii=False),
            language=language,
            license_name=license_name,
            stars_count=stars_count,
            forks_count=forks_count,
            latest_release_tag=latest_tag,
            releases_count=rels_cnt,
            tags_count=tags_count,
            assets_count=assets_cnt,
            assets_total_bytes=assets_bytes,
            upstream_updated_at=upstream_updated_at,
            last_synced_at=now_str(),
            sync_status="ok",
            sync_step="同步完成",
            last_error="",
        )
        add_log(
            project_id,
            title,
            "info",
            f"同步完成 · Tag {tags_count} 个 · Release {rels_cnt} 个 · 附件 {assets_cnt} 个 ({human_bytes(assets_bytes)})",
        )
    except Exception as exc:
        err_msg = str(exc)
        update_project_fields(
            project_id,
            sync_status="error",
            sync_step="同步出错",
            last_error=err_msg[:500],
        )
        add_log(project_id, title, "error", f"同步失败: {err_msg[:300]}")


async def ensure_gitea_personal_repo(repo_name: str, description: str = "", private: bool = False) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=20) as gt_client:
        r_get = await gt_client.get(
            f"{GITEA_INTERNAL_URL}/api/v1/repos/{GITEA_PERSONAL_OWNER}/{repo_name}",
            headers=gitea_headers(),
        )
        if r_get.status_code == 200:
            return r_get.json()

        r_create = await gt_client.post(
            f"{GITEA_INTERNAL_URL}/api/v1/user/repos",
            headers=gitea_headers(),
            json={
                "name": repo_name,
                "description": description[:250],
                "private": private,
                "auto_init": False,
            },
        )
        if r_create.status_code not in (200, 201):
            raise HTTPException(status_code=400, detail=f"创建个人仓库失败: {r_create.text[:250]}")
        return r_create.json()


async def reconcile_all_personal_github(respect_batch_limit: bool = True) -> dict[str, int]:
    if RECONCILE_LOCK.locked():
        return {"discovered_from_github": 0, "queued_personal": 0}

    async with RECONCILE_LOCK:
        cfg = get_settings()
        gh_tok = cfg.get("github_token", "").strip()
        gh_login = cfg.get("gh_user_login", "").strip()
        if not gh_tok or not gh_login or not cfg.get("gh_bidir_enabled", True):
            return {"discovered_from_github": 0, "queued_personal": 0}

        discovered = 0
        if cfg.get("gh_pull_own_repos", True):
            gh_repos: list[dict[str, Any]] = []
            page = 1
            async with httpx.AsyncClient(timeout=30, follow_redirects=True) as gh_client:
                while page <= 20:
                    r = await gh_api_request(
                        gh_client,
                        "GET",
                        f"https://api.github.com/user/repos?affiliation=owner&sort=updated&per_page=100&page={page}",
                        token=gh_tok,
                    )
                    if r.status_code != 200:
                        add_log(None, "GitHub 个人同步", "error", f"拉取个人仓库列表失败 ({r.status_code}): {r.text[:180]}")
                        break
                    arr = r.json()
                    if not isinstance(arr, list) or not arr:
                        break
                    for item in arr:
                        if item.get("fork") and not cfg.get("gh_include_forks", False):
                            continue
                        gh_repos.append(item)
                    if len(arr) < 100:
                        break
                    page += 1

            for gh_r in gh_repos:
                rname = gh_r.get("name") or ""
                rowner = (gh_r.get("owner") or {}).get("login") or gh_login
                if not rname:
                    continue
                safe_gt_name = re.sub(r"[^a-zA-Z0-9._-]+", "-", rname).strip("-.")
                is_priv = bool(gh_r.get("private", False))
                desc = gh_r.get("description") or ""
                lang = gh_r.get("language") or ""
                topics = gh_r.get("topics") or []

                await ensure_gitea_personal_repo(safe_gt_name, description=desc, private=is_priv)

                new_log_entry = None
                with DB_LOCK:
                    conn = get_conn()
                    try:
                        existing = conn.execute(
                            """
                            SELECT * FROM projects
                            WHERE (kind = 'personal' AND lower(gitea_repo) = lower(?))
                               OR (lower(gh_owner) = lower(?) AND lower(gh_repo) = lower(?))
                            """,
                            (safe_gt_name, rowner, rname),
                        ).fetchone()

                        if not existing:
                            cur = conn.execute(
                                """
                                INSERT INTO projects(
                                    kind, source_url, gh_owner, gh_repo, gitea_owner, gitea_repo,
                                    title, description, category, tags_json, language,
                                    is_private, gh_sync, sync_status, sync_step, created_at
                                ) VALUES ('personal', ?, ?, ?, ?, ?, ?, ?, '个人项目', ?, ?, ?, 1, 'queued', '从个人 GitHub 发现，排队拉取同步...', ?)
                                """,
                                (
                                    gh_r.get("html_url") or f"https://github.com/{rowner}/{rname}",
                                    rowner,
                                    rname,
                                    GITEA_PERSONAL_OWNER,
                                    safe_gt_name,
                                    rname,
                                    desc,
                                    json.dumps(topics[:8], ensure_ascii=False),
                                    lang,
                                    1 if is_priv else 0,
                                    now_str(),
                                ),
                            )
                            discovered += 1
                            pid_new = cur.lastrowid
                            conn.commit()
                            new_log_entry = (pid_new, rname, f"从个人 GitHub 自动发现仓库 {rowner}/{rname}，加入双向同步队列")
                        else:
                            if existing["kind"] == "personal" and existing["gh_sync"] and not existing["gh_repo"]:
                                conn.execute(
                                    "UPDATE projects SET gh_owner = ?, gh_repo = ?, source_url = ? WHERE id = ?",
                                    (rowner, rname, gh_r.get("html_url") or f"https://github.com/{rowner}/{rname}", existing["id"]),
                                )
                                conn.commit()
                    finally:
                        conn.close()
                if new_log_entry:
                    add_log(new_log_entry[0], new_log_entry[1], "info", new_log_entry[2])

        conn = get_conn()
        p_rows = conn.execute(
            "SELECT id, last_synced_at FROM projects WHERE kind = 'personal' AND gh_sync = 1 AND auto_sync = 1 ORDER BY last_synced_at ASC"
        ).fetchall()
        conn.close()

        batch_cap = int(cfg.get("max_repos_per_cycle") or 0)
        selected_rows = p_rows[:batch_cap] if (respect_batch_limit and batch_cap > 0) else p_rows
        for r in selected_rows:
            enqueue_sync(r["id"])

        return {"discovered_from_github": discovered, "queued_personal": len(selected_rows)}


def enqueue_sync(project_id: int):
    if project_id not in QUEUED_IDS and project_id not in ACTIVE_SYNC_IDS:
        QUEUED_IDS.add(project_id)
        update_project_fields(project_id, sync_status="queued", sync_step="排队等待执行...")
        SYNC_QUEUE.put_nowait(project_id)


async def sync_worker_loop(worker_idx: int):
    """Dynamic concurrency-aware worker with configurable inter-repo cooldown."""
    while True:
        cfg = get_settings()
        max_conc = max(1, min(4, int(cfg.get("max_concurrent_syncs") or 1)))
        if cfg.get("sync_paused") or worker_idx >= max_conc:
            await asyncio.sleep(2.0)
            continue

        try:
            pid = await asyncio.wait_for(SYNC_QUEUE.get(), timeout=2.0)
        except asyncio.TimeoutError:
            continue

        # Re-check pause right after dequeue
        cfg = get_settings()
        if cfg.get("sync_paused"):
            SYNC_QUEUE.put_nowait(pid)
            SYNC_QUEUE.task_done()
            await asyncio.sleep(2.0)
            continue

        QUEUED_IDS.discard(pid)
        ACTIVE_SYNC_IDS.add(pid)
        try:
            await run_sync_for_project(pid)
        finally:
            ACTIVE_SYNC_IDS.discard(pid)
            SYNC_QUEUE.task_done()

        # Gentle inter-repository cooldown when more items remain in queue
        cooldown = max(0, int(get_settings().get("repo_cooldown_seconds") or 0))
        if cooldown > 0 and not SYNC_QUEUE.empty():
            await asyncio.sleep(cooldown)


async def periodic_scheduler_loop():
    while True:
        await asyncio.sleep(180)
        try:
            cfg = get_settings()
            if cfg.get("sync_paused") or is_in_quiet_hours(cfg) or is_quota_below_floor(cfg):
                continue

            now_ts = time.time()
            personal_interval_hrs = max(1, int(cfg.get("sync_interval_hours") or 6))
            stars_interval_hrs = max(1, int(cfg.get("stars_sync_interval_hours") or 24))
            personal_cutoff = now_ts - personal_interval_hrs * 3600
            stars_cutoff = now_ts - stars_interval_hrs * 3600
            batch_cap = int(cfg.get("max_repos_per_cycle") or 0)

            candidates: list[tuple[float, int]] = []

            conn = get_conn()
            rows = conn.execute(
                "SELECT id, kind, gh_sync, last_synced_at, sync_status FROM projects WHERE auto_sync = 1"
            ).fetchall()
            conn.close()

            need_cloud_discover = False
            for r in rows:
                if r["sync_status"] == "syncing" or r["id"] in QUEUED_IDS:
                    continue
                cutoff = personal_cutoff if r["kind"] == "personal" else stars_cutoff
                last_str = r["last_synced_at"]
                if not last_str:
                    candidates.append((0.0, r["id"]))
                    if r["kind"] == "personal" and r["gh_sync"]:
                        need_cloud_discover = True
                    continue
                try:
                    ts = datetime.strptime(last_str, "%Y-%m-%d %H:%M:%S").timestamp()
                    if ts < cutoff:
                        candidates.append((ts, r["id"]))
                        if r["kind"] == "personal" and r["gh_sync"]:
                            need_cloud_discover = True
                except Exception:
                    candidates.append((0.0, r["id"]))

            if need_cloud_discover and cfg.get("github_token") and cfg.get("gh_user_login") and cfg.get("gh_bidir_enabled"):
                await reconcile_all_personal_github(respect_batch_limit=True)
                continue

            # Oldest synced first, capped by max_repos_per_cycle
            candidates.sort(key=lambda x: x[0])
            if batch_cap > 0:
                candidates = candidates[:batch_cap]
            for _, pid in candidates:
                enqueue_sync(pid)
        except Exception:
            pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    await ensure_gitea_ready()
    await refresh_gh_rate_limit_free()
    worker_tasks = [
        asyncio.create_task(sync_worker_loop(0)),
        asyncio.create_task(sync_worker_loop(1)),
        asyncio.create_task(sync_worker_loop(2)),
        asyncio.create_task(sync_worker_loop(3)),
        asyncio.create_task(periodic_scheduler_loop()),
    ]
    conn = get_conn()
    q_rows = conn.execute("SELECT id FROM projects WHERE sync_status = 'queued'").fetchall()
    conn.close()
    for r in q_rows:
        enqueue_sync(r["id"])
    yield
    for t in worker_tasks:
        t.cancel()


app = FastAPI(title="GitVault 好项目集锦与个人代码库", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="/app/static"), name="static")


@app.exception_handler(Exception)
async def global_json_exception_handler(request: Request, exc: Exception):
    return JSONResponse(
        status_code=500,
        content={"detail": f"服务端内部异常 ({type(exc).__name__}): {str(exc)[:300]}"},
    )


# ==================== Request Models ====================

class AddGitHubRequest(BaseModel):
    urls_text: str
    category: str = ""
    personal_note: str = ""
    tags: list[str] = []
    pinned: bool = False


class UpdateProjectRequest(BaseModel):
    title: Optional[str] = None
    personal_note: Optional[str] = None
    ai_summary: Optional[str] = None
    category: Optional[str] = None
    tags: Optional[list[str]] = None
    pinned: Optional[bool] = None
    auto_sync: Optional[bool] = None
    gh_sync: Optional[bool] = None
    is_private: Optional[bool] = None


class CreatePersonalRequest(BaseModel):
    repo_name: str
    title: str = ""
    description: str = ""
    personal_note: str = ""
    category: str = "个人项目"
    tags: list[str] = []
    private: bool = False
    gh_sync: bool = True


class EnsurePersonalRequest(BaseModel):
    repo_name: str
    title: str = ""
    local_path: str = ""
    personal_note: str = ""
    private: bool = False


class PushedPersonalRequest(BaseModel):
    repo_name: str
    commit_msg: str = ""


class ImportStarsRequest(BaseModel):
    github_username: str
    limit: int = 20


class ConnectGitHubAccountRequest(BaseModel):
    token: str = ""
    gh_bidir_enabled: bool = True
    gh_pull_own_repos: bool = True
    gh_push_local_repos: bool = True
    gh_sync_releases: bool = True
    gh_include_forks: bool = False
    trigger_sync_now: bool = True


class PauseQueueRequest(BaseModel):
    paused: bool


class ApplyPresetRequest(BaseModel):
    preset: str


class SanitizePreviewRequest(BaseModel):
    sample_text: str
    gh_sanitize_enabled: bool = True
    gh_sanitize_redact_secrets: bool = True
    gh_sanitize_redact_ips_paths: bool = True
    gh_sanitize_noreply_email: bool = True
    gh_sanitize_custom_words: str = ""


# ==================== API Routes ====================

@app.get("/", response_class=HTMLResponse)
async def index_page():
    return FileResponse("/app/static/index.html")


@app.get("/api/overview")
async def get_overview():
    conn = get_conn()
    rows = conn.execute("SELECT * FROM projects ORDER BY pinned DESC, id DESC").fetchall()
    logs = conn.execute("SELECT * FROM sync_logs ORDER BY id DESC LIMIT 50").fetchall()
    conn.close()
    cfg = get_settings()

    projects = [serialize_project(r) for r in rows]
    gh_projects = [p for p in projects if p["kind"] == "github_star"]
    my_projects = [p for p in projects if p["kind"] == "personal"]

    total_releases = sum(p["releases_count"] for p in projects)
    total_tags = sum(p["tags_count"] for p in projects)
    total_assets = sum(p["assets_count"] for p in projects)
    total_bytes = sum(p["assets_total_bytes"] for p in projects)
    syncing_cnt = sum(1 for p in projects if p["sync_status"] in ("queued", "syncing"))
    cloud_linked_cnt = sum(1 for p in my_projects if p.get("gh_repo") and p.get("gh_sync"))

    cat_counts: dict[str, int] = {}
    for p in projects:
        c = p.get("category") or "未分类"
        cat_counts[c] = cat_counts.get(c, 0) + 1

    return {
        "stats": {
            "total_projects": len(projects),
            "github_stars_count": len(gh_projects),
            "personal_count": len(my_projects),
            "personal_cloud_linked": cloud_linked_cnt,
            "total_releases": total_releases,
            "total_tags": total_tags,
            "total_assets": total_assets,
            "total_assets_human": human_bytes(total_bytes),
            "syncing_count": syncing_cnt,
            "queued_count": SYNC_QUEUE.qsize(),
            "active_workers": len(ACTIVE_SYNC_IDS),
            "sync_paused": bool(cfg.get("sync_paused", False)),
            "in_quiet_hours": is_in_quiet_hours(cfg),
        },
        "rate_limit": dict(GH_RATE_LIMIT),
        "sync_rules": {
            "sync_paused": bool(cfg.get("sync_paused", False)),
            "max_concurrent_syncs": int(cfg.get("max_concurrent_syncs") or 1),
            "repo_cooldown_seconds": int(cfg.get("repo_cooldown_seconds") or 8),
            "api_delay_ms": int(cfg.get("api_delay_ms") or 400),
            "asset_delay_seconds": int(cfg.get("asset_delay_seconds") or 2),
            "max_repos_per_cycle": int(cfg.get("max_repos_per_cycle") or 8),
            "min_remaining_quota": int(cfg.get("min_remaining_quota") or 300),
            "smart_skip_unchanged": bool(cfg.get("smart_skip_unchanged", True)),
            "sync_interval_hours": int(cfg.get("sync_interval_hours") or 6),
            "stars_sync_interval_hours": int(cfg.get("stars_sync_interval_hours") or 24),
            "quiet_hours_enabled": bool(cfg.get("quiet_hours_enabled", False)),
            "quiet_hours_start": int(cfg.get("quiet_hours_start") or 9),
            "quiet_hours_end": int(cfg.get("quiet_hours_end") or 18),
            "max_releases_per_repo": int(cfg.get("max_releases_per_repo") or 0),
            "max_asset_size_mb": int(cfg.get("max_asset_size_mb") or 0),
            "skip_asset_patterns": str(cfg.get("skip_asset_patterns") or ""),
            "gh_sanitize_enabled": bool(cfg.get("gh_sanitize_enabled", True)),
            "gh_sanitize_strip_env_files": bool(cfg.get("gh_sanitize_strip_env_files", True)),
            "gh_sanitize_redact_secrets": bool(cfg.get("gh_sanitize_redact_secrets", True)),
            "gh_sanitize_redact_ips_paths": bool(cfg.get("gh_sanitize_redact_ips_paths", True)),
            "gh_sanitize_noreply_email": bool(cfg.get("gh_sanitize_noreply_email", True)),
            "gh_sanitize_custom_words": str(cfg.get("gh_sanitize_custom_words") or ""),
        },
        "gh_account": {
            "connected": bool(cfg.get("github_token") and cfg.get("gh_user_login")),
            "login": cfg.get("gh_user_login", ""),
            "name": cfg.get("gh_user_name", ""),
            "avatar": cfg.get("gh_user_avatar", ""),
            "scopes": cfg.get("gh_user_scopes", ""),
            "connected_at": cfg.get("gh_connected_at", ""),
            "gh_bidir_enabled": bool(cfg.get("gh_bidir_enabled", True)),
            "gh_pull_own_repos": bool(cfg.get("gh_pull_own_repos", True)),
            "gh_push_local_repos": bool(cfg.get("gh_push_local_repos", True)),
            "gh_sync_releases": bool(cfg.get("gh_sync_releases", True)),
            "gh_include_forks": bool(cfg.get("gh_include_forks", False)),
        },
        "categories": CATEGORIES,
        "category_counts": cat_counts,
        "gitea_public_url": GITEA_PUBLIC_URL,
        "portal_public_url": PORTAL_PUBLIC_URL,
        "gitea_admin_user": GITEA_ADMIN_USER,
        "projects": projects,
        "logs": [dict(l) for l in logs],
    }


# ==================== Rate-Limit & Queue Control Endpoints ====================

@app.get("/api/github/rate-limit")
async def api_get_rate_limit():
    return await refresh_gh_rate_limit_free()


@app.post("/api/sync/pause")
async def api_pause_queue(req: PauseQueueRequest):
    save_settings({"sync_paused": req.paused})
    add_log(None, "同步调度器", "info", "已手动暂停后台同步队列" if req.paused else "已恢复后台同步队列执行")
    return {"ok": True, "sync_paused": req.paused}


@app.post("/api/sync/clear-queue")
async def api_clear_queue():
    drained = 0
    while not SYNC_QUEUE.empty():
        try:
            pid = SYNC_QUEUE.get_nowait()
            QUEUED_IDS.discard(pid)
            SYNC_QUEUE.task_done()
            drained += 1
        except asyncio.QueueEmpty:
            break
    QUEUED_IDS.clear()
    with DB_LOCK:
        conn = get_conn()
        conn.execute("UPDATE projects SET sync_status = 'ok', sync_step = '已移出等待队列' WHERE sync_status = 'queued'")
        conn.commit()
        conn.close()
    add_log(None, "同步调度器", "info", f"已清空等待中的排队任务（共移除 {drained} 个待执行项目）")
    return {"ok": True, "cleared": drained}


@app.post("/api/sync/apply-preset")
async def api_apply_sync_preset(req: ApplyPresetRequest):
    preset_data = SYNC_PRESETS.get(req.preset)
    if not preset_data:
        raise HTTPException(status_code=400, detail="未知的同步规则预设档位")
    saved = save_settings(preset_data)
    names = {"safe": "普通账号防限速稳妥模式", "balanced": "均衡标准模式", "full": "全量深度归档模式"}
    add_log(None, "同步规则", "success", f"已切换同步规则预设为：{names.get(req.preset, req.preset)}")
    return saved


# ==================== Personal GitHub Account Bidirectional Endpoints ====================

@app.post("/api/github/account/connect")
async def connect_github_account(req: ConnectGitHubAccountRequest):
    cfg = get_settings()
    tok = req.token.strip() or cfg.get("github_token", "").strip()
    if not tok:
        raise HTTPException(status_code=400, detail="请填入你的 GitHub Personal Access Token")

    async with httpx.AsyncClient(timeout=20, follow_redirects=True) as gh_client:
        r = await gh_client.get("https://api.github.com/user", headers=github_headers(tok))
        _record_gh_ratelimit_headers(r.headers)
        if r.status_code != 200:
            raise HTTPException(
                status_code=400,
                detail=f"GitHub Token 验证失败 ({r.status_code})，请检查 Token 是否有效且未过期",
            )
        u = r.json()
        scopes = r.headers.get("x-oauth-scopes", "")

    login = u.get("login") or ""
    save_settings({
        "github_token": tok,
        "gh_user_login": login,
        "gh_user_name": u.get("name") or login,
        "gh_user_avatar": u.get("avatar_url") or "",
        "gh_user_scopes": scopes,
        "gh_connected_at": cfg.get("gh_connected_at") or now_str(),
        "gh_bidir_enabled": req.gh_bidir_enabled,
        "gh_pull_own_repos": req.gh_pull_own_repos,
        "gh_push_local_repos": req.gh_push_local_repos,
        "gh_sync_releases": req.gh_sync_releases,
        "gh_include_forks": req.gh_include_forks,
    })

    await refresh_gh_rate_limit_free()
    add_log(None, "GitHub 个人账号", "success", f"已成功绑定 GitHub 账号 @{login}，个人项目双向同步已配置")

    if req.trigger_sync_now and req.gh_bidir_enabled:
        asyncio.create_task(reconcile_all_personal_github(respect_batch_limit=True))

    return {
        "ok": True,
        "login": login,
        "name": u.get("name") or login,
        "avatar": u.get("avatar_url") or "",
        "scopes": scopes,
        "public_repos": u.get("public_repos", 0),
        "private_repos": u.get("total_private_repos", 0),
    }


@app.post("/api/github/account/disconnect")
async def disconnect_github_account():
    save_settings({
        "github_token": "",
        "gh_user_login": "",
        "gh_user_name": "",
        "gh_user_avatar": "",
        "gh_user_scopes": "",
        "gh_connected_at": "",
    })
    add_log(None, "GitHub 个人账号", "info", "已断开个人 GitHub 账号连接（本地仓库与历史数据均完整保留）")
    return {"ok": True}


@app.post("/api/github/account/reconcile")
async def trigger_personal_github_reconcile(respect_batch: bool = Query(True)):
    cfg = get_settings()
    if not cfg.get("github_token") or not cfg.get("gh_user_login"):
        raise HTTPException(status_code=400, detail="请先通过 Token 连接你的个人 GitHub 账号")
    res = await reconcile_all_personal_github(respect_batch_limit=respect_batch)
    return res


def allocate_star_repo_name(conn: sqlite3.Connection, gh_owner: str, gh_repo: str) -> str:
    clean_repo = re.sub(r"\.(git|wiki)$", "", gh_repo, flags=re.I)
    base = re.sub(r"[^a-zA-Z0-9._-]+", "-", clean_repo).strip("-.") or "repo"
    clash = conn.execute(
        "SELECT id FROM projects WHERE gitea_owner = ? AND lower(gitea_repo) = lower(?)",
        (GITEA_STARS_ORG, base),
    ).fetchone()
    if not clash:
        return base
    return re.sub(r"[^a-zA-Z0-9._-]+", "-", f"{gh_owner}__{base}").strip("-.")


@app.post("/api/projects/github")
async def add_github_projects(req: AddGitHubRequest):
    lines = [ln.strip() for ln in re.split(r"[\r\n,;\s]+", req.urls_text) if ln.strip()]
    parsed_items: list[tuple[str, str]] = []
    seen = set()
    for token in lines:
        pair = parse_github_input(token)
        if pair:
            key = f"{pair[0].lower()}/{pair[1].lower()}"
            if key not in seen:
                seen.add(key)
                parsed_items.append(pair)

    if not parsed_items:
        raise HTTPException(status_code=400, detail="未识别到有效的 GitHub 仓库链接或 owner/repo 格式")

    added = []
    existed = []
    pids_to_enqueue: list[int] = []

    with DB_LOCK:
        conn = get_conn()
        try:
            for gh_owner, gh_repo in parsed_items:
                row = conn.execute(
                    "SELECT * FROM projects WHERE lower(gh_owner) = lower(?) AND lower(gh_repo) = lower(?)",
                    (gh_owner, gh_repo),
                ).fetchone()
                if row:
                    existed.append(serialize_project(row))
                    pids_to_enqueue.append(row["id"])
                    continue

                gitea_repo = allocate_star_repo_name(conn, gh_owner, gh_repo)
                cur = conn.execute(
                    """
                    INSERT INTO projects(
                        kind, source_url, gh_owner, gh_repo, gitea_owner, gitea_repo,
                        title, category, personal_note, tags_json, pinned,
                        sync_status, sync_step, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', '已加入同步队列...', ?)
                    """,
                    (
                        "github_star",
                        f"https://github.com/{gh_owner}/{gh_repo}",
                        gh_owner,
                        gh_repo,
                        GITEA_STARS_ORG,
                        gitea_repo,
                        f"{gh_owner}/{gh_repo}",
                        req.category or "未分类",
                        req.personal_note.strip(),
                        json.dumps(req.tags, ensure_ascii=False),
                        1 if req.pinned else 0,
                        now_str(),
                    ),
                )
                pid = cur.lastrowid
                new_row = conn.execute("SELECT * FROM projects WHERE id = ?", (pid,)).fetchone()
                added.append(serialize_project(new_row))
                pids_to_enqueue.append(pid)
            conn.commit()
        finally:
            conn.close()

    # Enqueue & log strictly AFTER the SQLite write transaction has committed and closed!
    for pid in pids_to_enqueue:
        enqueue_sync(pid)

    for item in added:
        add_log(item["id"], item["title"], "info", "已投递 GitHub 好项目，按防限速规则排队拉取")

    return {"added": added, "existed": existed}


@app.post("/api/github/import-stars")
async def import_github_stars(req: ImportStarsRequest):
    username = req.github_username.strip()
    if not username:
        raise HTTPException(status_code=400, detail="请输入 GitHub 用户名")
    cfg = get_settings()
    gh_tok = cfg.get("github_token", "")
    limit = max(1, min(200, req.limit))

    repos_found: list[dict[str, Any]] = []
    page = 1
    async with httpx.AsyncClient(timeout=30, follow_redirects=True) as client:
        while len(repos_found) < limit:
            r = await gh_api_request(
                client,
                "GET",
                f"https://api.github.com/users/{username}/starred?per_page=50&page={page}",
                token=gh_tok,
            )
            if r.status_code != 200:
                raise HTTPException(status_code=400, detail=f"读取 GitHub Stars 失败 ({r.status_code}): {r.text[:200]}")
            arr = r.json()
            if not isinstance(arr, list) or not arr:
                break
            repos_found.extend(arr)
            if len(arr) < 50:
                break
            page += 1

    repos_found = repos_found[:limit]
    urls_text = "\n".join(item["html_url"] for item in repos_found if item.get("html_url"))
    if not urls_text:
        return {"added": [], "existed": []}
    return await add_github_projects(AddGitHubRequest(urls_text=urls_text))


@app.patch("/api/projects/{project_id}")
async def update_project(project_id: int, req: UpdateProjectRequest):
    conn = get_conn()
    row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
    conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="项目不存在")

    updates: dict[str, Any] = {}
    if req.title is not None:
        updates["title"] = req.title.strip() or row["title"]
    if req.personal_note is not None:
        updates["personal_note"] = req.personal_note
    if req.ai_summary is not None:
        updates["ai_summary"] = req.ai_summary
    if req.category is not None:
        updates["category"] = req.category
    if req.tags is not None:
        updates["tags_json"] = json.dumps([t.strip() for t in req.tags if t.strip()], ensure_ascii=False)
    if req.pinned is not None:
        updates["pinned"] = 1 if req.pinned else 0
    if req.auto_sync is not None:
        updates["auto_sync"] = 1 if req.auto_sync else 0
    if req.gh_sync is not None:
        updates["gh_sync"] = 1 if req.gh_sync else 0
    if req.is_private is not None and row["kind"] == "personal":
        priv_bool = bool(req.is_private)
        was_private = bool(row["is_private"])
        update_project_fields(project_id, is_private=1 if priv_bool else 0)
        # Mandatory rule: before flipping a Private repo to Public, force full clean-history desensitization & Tag/Release completion!
        if was_private and not priv_bool and project_id not in ACTIVE_SYNC_IDS:
            ACTIVE_SYNC_IDS.add(project_id)
            try:
                await run_sync_for_project(project_id, force_ai=False, force_resanitize=True)
            finally:
                ACTIVE_SYNC_IDS.discard(project_id)
        async with httpx.AsyncClient(timeout=20, follow_redirects=True) as client:
            await client.patch(
                f"{GITEA_INTERNAL_URL}/api/v1/repos/{row['gitea_owner']}/{row['gitea_repo']}",
                headers=gitea_headers(),
                json={"private": priv_bool},
            )
            cfg = get_settings()
            gh_tok = cfg.get("github_token", "").strip()
            gh_owner = row["gh_owner"] or cfg.get("gh_user_login", "").strip()
            gh_repo = row["gh_repo"]
            if gh_tok and gh_owner and gh_repo:
                r_vis = await gh_api_request(
                    client,
                    "PATCH",
                    f"https://api.github.com/repos/{gh_owner}/{gh_repo}",
                    token=gh_tok,
                    json={"private": priv_bool},
                )
                if r_vis.status_code not in (200, 201):
                    raise HTTPException(
                        status_code=400,
                        detail=f"修改 GitHub 仓库可见性失败 ({r_vis.status_code}): {r_vis.text[:200]}",
                    )
        add_log(
            project_id,
            row["title"],
            "success",
            f"已将仓库可见性切换为：{'私有 (Private)' if priv_bool else '公开 (Public，已完成强制脱敏与版本核验)'}",
        )

    update_project_fields(project_id, **updates)
    if req.gh_sync is True and row["kind"] == "personal":
        enqueue_sync(project_id)

    conn = get_conn()
    updated = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
    conn.close()
    return serialize_project(updated)


@app.post("/api/github/sanitize-preview")
async def api_sanitize_preview(req: SanitizePreviewRequest):
    cfg = get_settings()
    merged_cfg = dict(cfg)
    merged_cfg.update({
        "gh_sanitize_enabled": req.gh_sanitize_enabled,
        "gh_sanitize_redact_secrets": req.gh_sanitize_redact_secrets,
        "gh_sanitize_redact_ips_paths": req.gh_sanitize_redact_ips_paths,
        "gh_sanitize_noreply_email": req.gh_sanitize_noreply_email,
        "gh_sanitize_custom_words": req.gh_sanitize_custom_words,
    })
    sanitized, hits = sanitize_text_for_github(req.sample_text, merged_cfg, is_metadata=False)
    return {"sanitized_text": sanitized, "redacted_count": hits}


@app.post("/api/projects/{project_id}/resanitize-github")
async def trigger_project_resanitize_github(project_id: int):
    conn = get_conn()
    try:
        row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
    finally:
        conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="项目不存在")
    if row["kind"] != "personal":
        raise HTTPException(status_code=400, detail="仅个人项目支持上传 GitHub 脱敏重推")
    if project_id in ACTIVE_SYNC_IDS:
        return {"ok": True, "already_running": True}

    async def _run_resanitize():
        if project_id in ACTIVE_SYNC_IDS:
            return
        ACTIVE_SYNC_IDS.add(project_id)
        try:
            await run_sync_for_project(project_id, force_ai=False, force_resanitize=True)
        finally:
            ACTIVE_SYNC_IDS.discard(project_id)

    asyncio.create_task(_run_resanitize())
    return {"ok": True}


@app.post("/api/projects/{project_id}/sync")
async def trigger_project_sync(project_id: int, force_ai: bool = Query(False)):
    conn = get_conn()
    try:
        row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
    finally:
        conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="项目不存在")

    if project_id in ACTIVE_SYNC_IDS:
        return {"ok": True, "already_running": True}

    if force_ai:
        async def _run_forced():
            if project_id in ACTIVE_SYNC_IDS:
                return
            ACTIVE_SYNC_IDS.add(project_id)
            try:
                await run_sync_for_project(project_id, force_ai=True)
            finally:
                ACTIVE_SYNC_IDS.discard(project_id)
        asyncio.create_task(_run_forced())
    else:
        enqueue_sync(project_id)
    return {"ok": True}


@app.post("/api/projects/sync-all")
async def trigger_sync_all(respect_batch: bool = Query(True)):
    cfg = get_settings()
    batch_cap = int(cfg.get("max_repos_per_cycle") or 0)

    conn = get_conn()
    rows = conn.execute(
        "SELECT id FROM projects WHERE auto_sync = 1 ORDER BY last_synced_at ASC"
    ).fetchall()
    conn.close()

    selected = rows[:batch_cap] if (respect_batch and batch_cap > 0) else rows
    for r in selected:
        enqueue_sync(r["id"])

    return {"queued_count": len(selected), "total_eligible": len(rows), "batch_capped": bool(respect_batch and batch_cap > 0 and len(rows) > batch_cap)}


@app.get("/api/projects/{project_id}/detail")
async def get_project_detail(project_id: int):
    conn = get_conn()
    row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
    logs = conn.execute(
        "SELECT * FROM sync_logs WHERE project_id = ? ORDER BY id DESC LIMIT 30", (project_id,)
    ).fetchall()
    conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="项目不存在")

    proj = serialize_project(row)
    releases = []
    tags = []
    readme_md = ""

    async with httpx.AsyncClient(timeout=20) as gt_client:
        r_rel = await gt_client.get(
            f"{GITEA_INTERNAL_URL}/api/v1/repos/{proj['gitea_owner']}/{proj['gitea_repo']}/releases?limit=30",
            headers=gitea_headers(),
        )
        if r_rel.status_code == 200 and isinstance(r_rel.json(), list):
            for rel in r_rel.json():
                assets = []
                for a in (rel.get("assets") or []):
                    dl = a.get("browser_download_url") or ""
                    if dl.startswith(GITEA_INTERNAL_URL):
                        dl = GITEA_PUBLIC_URL + dl[len(GITEA_INTERNAL_URL):]
                    assets.append({
                        "name": a.get("name"),
                        "size_human": human_bytes(int(a.get("size") or 0)),
                        "download_url": dl,
                    })
                releases.append({
                    "id": rel.get("id"),
                    "tag_name": rel.get("tag_name"),
                    "name": rel.get("name") or rel.get("tag_name"),
                    "prerelease": rel.get("prerelease"),
                    "published_at": rel.get("published_at") or rel.get("created_at"),
                    "body": (rel.get("body") or "")[:1500],
                    "assets": assets,
                })

        r_tags = await gt_client.get(
            f"{GITEA_INTERNAL_URL}/api/v1/repos/{proj['gitea_owner']}/{proj['gitea_repo']}/tags?limit=40",
            headers=gitea_headers(),
        )
        if r_tags.status_code == 200 and isinstance(r_tags.json(), list):
            tags = [{"name": t.get("name"), "id": (t.get("id") or "")[:8]} for t in r_tags.json()]

        r_rd = await gt_client.get(
            f"{GITEA_INTERNAL_URL}/api/v1/repos/{proj['gitea_owner']}/{proj['gitea_repo']}/readme",
            headers=gitea_headers(),
        )
        if r_rd.status_code == 200:
            b64 = r_rd.json().get("content", "")
            if b64:
                readme_md = base64.b64decode(b64).decode("utf-8", errors="replace")[:12000]

    return {
        "project": proj,
        "releases": releases,
        "tags": tags,
        "readme": readme_md,
        "logs": [dict(l) for l in logs],
    }


@app.delete("/api/projects/{project_id}")
async def delete_project(project_id: int, delete_gitea_repo: bool = Query(True)):
    conn = get_conn()
    row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
    if not row:
        conn.close()
        raise HTTPException(status_code=404, detail="项目不存在")
    conn.close()

    if delete_gitea_repo:
        async with httpx.AsyncClient(timeout=20) as gt_client:
            await gt_client.delete(
                f"{GITEA_INTERNAL_URL}/api/v1/repos/{row['gitea_owner']}/{row['gitea_repo']}",
                headers=gitea_headers(),
            )

    with DB_LOCK:
        conn = get_conn()
        conn.execute("DELETE FROM projects WHERE id = ?", (project_id,))
        conn.commit()
        conn.close()
    add_log(None, row["title"], "info", f"已移除项目 {row['title']}（仅移除本地归档，不会删除云端 GitHub 仓库）")
    return {"ok": True}


# ==================== Personal Repo Management & Auto-Upload ====================

@app.post("/api/personal/create")
async def create_personal_project(req: CreatePersonalRequest):
    repo_name = re.sub(r"[^a-zA-Z0-9._-]+", "-", req.repo_name.strip()).strip("-.")
    if not repo_name:
        raise HTTPException(status_code=400, detail="请输入合法的英文/数字仓库名")

    await ensure_gitea_personal_repo(repo_name, description=req.description, private=req.private)

    with DB_LOCK:
        conn = get_conn()
        try:
            row = conn.execute(
                "SELECT * FROM projects WHERE gitea_owner = ? AND lower(gitea_repo) = lower(?)",
                (GITEA_PERSONAL_OWNER, repo_name),
            ).fetchone()
            if not row:
                cur = conn.execute(
                    """
                    INSERT INTO projects(
                        kind, gitea_owner, gitea_repo, title, description, personal_note,
                        category, tags_json, is_private, gh_sync, sync_status, sync_step, last_synced_at, created_at
                    ) VALUES ('personal', ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ok', '等待推送代码', ?, ?)
                    """,
                    (
                        GITEA_PERSONAL_OWNER,
                        repo_name,
                        req.title.strip() or repo_name,
                        req.description.strip(),
                        req.personal_note.strip(),
                        req.category or "个人项目",
                        json.dumps(req.tags, ensure_ascii=False),
                        1 if req.private else 0,
                        1 if req.gh_sync else 0,
                        now_str(),
                        now_str(),
                    ),
                )
                row = conn.execute("SELECT * FROM projects WHERE id = ?", (cur.lastrowid,)).fetchone()
            conn.commit()
        finally:
            conn.close()

    add_log(row["id"], row["title"], "success", f"已创建个人项目仓库 {GITEA_PERSONAL_OWNER}/{repo_name}")
    cfg = get_settings()
    if req.gh_sync and cfg.get("github_token") and cfg.get("gh_user_login"):
        enqueue_sync(row["id"])
    return serialize_project(row)


@app.post("/api/personal/ensure")
async def api_personal_ensure(req: EnsurePersonalRequest):
    repo_name = re.sub(r"[^a-zA-Z0-9._-]+", "-", req.repo_name.strip()).strip("-.")
    clean_desc = f"个人自动同步项目 · {req.title.strip() or repo_name}"
    await ensure_gitea_personal_repo(repo_name, description=clean_desc, private=req.private)

    with DB_LOCK:
        conn = get_conn()
        try:
            row = conn.execute(
                "SELECT * FROM projects WHERE gitea_owner = ? AND lower(gitea_repo) = lower(?)",
                (GITEA_PERSONAL_OWNER, repo_name),
            ).fetchone()
            if not row:
                cur = conn.execute(
                    """
                    INSERT INTO projects(
                        kind, gitea_owner, gitea_repo, title, local_path, personal_note,
                        category, is_private, gh_sync, sync_status, sync_step, last_synced_at, created_at
                    ) VALUES ('personal', ?, ?, ?, ?, ?, '个人项目', ?, 1, 'syncing', '正在接收本地自动推送...', ?, ?)
                    """,
                    (
                        GITEA_PERSONAL_OWNER,
                        repo_name,
                        req.title.strip() or repo_name,
                        req.local_path,
                        req.personal_note.strip(),
                        1 if req.private else 0,
                        now_str(),
                        now_str(),
                    ),
                )
                pid = cur.lastrowid
            else:
                pid = row["id"]
                updates: dict[str, Any] = {"local_path": req.local_path or row["local_path"]}
                if req.personal_note.strip() and not row["personal_note"]:
                    updates["personal_note"] = req.personal_note.strip()
                cols = ", ".join(f"{k} = ?" for k in updates.keys())
                conn.execute(f"UPDATE projects SET {cols} WHERE id = ?", list(updates.values()) + [pid])
            conn.commit()
            row = conn.execute("SELECT * FROM projects WHERE id = ?", (pid,)).fetchone()
        finally:
            conn.close()

    return {
        "project_id": row["id"],
        "repo_name": repo_name,
        "web_url": f"{GITEA_PUBLIC_URL}/{GITEA_PERSONAL_OWNER}/{repo_name}",
    }


@app.post("/api/personal/pushed")
async def api_personal_pushed(req: PushedPersonalRequest):
    repo_name = re.sub(r"[^a-zA-Z0-9._-]+", "-", req.repo_name.strip()).strip("-.")
    conn = get_conn()
    row = conn.execute(
        "SELECT * FROM projects WHERE gitea_owner = ? AND lower(gitea_repo) = lower(?)",
        (GITEA_PERSONAL_OWNER, repo_name),
    ).fetchone()
    conn.close()
    if row:
        add_log(row["id"], row["title"], "success", f"本地个人项目上传成功 ({req.commit_msg or '最新快照'})，自动检查云端同步")
        enqueue_sync(row["id"])
    return {"ok": True}


@app.get("/api/client/gitvault_autosync.py", response_class=PlainTextResponse)
async def download_autosync_script():
    tpl = Path("/app/static/autosync_template.py").read_text(encoding="utf-8")
    tok = get_gitea_token()
    code = (
        tpl.replace("__PORTAL_URL__", PORTAL_PUBLIC_URL)
        .replace("__GITEA_URL__", GITEA_PUBLIC_URL)
        .replace("__GITEA_USER__", GITEA_PERSONAL_OWNER)
        .replace("__GITEA_TOKEN__", tok)
    )
    return PlainTextResponse(
        content=code,
        headers={"Content-Disposition": 'attachment; filename="gitvault_autosync.py"'},
    )


@app.get("/api/client/install_windows_sync.ps1", response_class=PlainTextResponse)
async def download_windows_installer(
    workspace: str = Query("D:\\Projects"),
    interval_min: int = Query(30),
):
    safe_ws = workspace.replace('"', "")
    interval_min = max(5, min(1440, interval_min))
    ps_script = f"""# GitVault 本地个人项目自动同步 Windows 一键安装脚本
$ErrorActionPreference = "Stop"
$InstallDir = "$HOME\\.gitvault-sync"
New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null

$ScriptPath = Join-Path $InstallDir "gitvault_autosync.py"
Write-Host "==> 正在从 GitVault 服务器下载预配置同步客户端..." -ForegroundColor Cyan
Invoke-WebRequest -Uri "{PORTAL_PUBLIC_URL}/api/client/gitvault_autosync.py" -OutFile $ScriptPath -UseBasicParsing

if (-not (Test-Path "{safe_ws}")) {{
    Write-Host "==> 提示: 目录 {safe_ws} 尚不存在，正在为你创建..." -ForegroundColor Yellow
    New-Item -ItemType Directory -Force -Path "{safe_ws}" | Out-Null
}}

Write-Host "==> 正在执行首次立即扫描与上传 ({safe_ws})..." -ForegroundColor Green
python $ScriptPath --workspace "{safe_ws}" --once

$TaskName = "GitVault-Personal-AutoSync"
$PythonExe = (Get-Command python).Source
$Action = New-ScheduledTaskAction -Execute $PythonExe -Argument "`"$ScriptPath`" --workspace `"{safe_ws}`" --once"
$Trigger = New-ScheduledTaskTrigger -Once -At (Get-Date) -RepetitionInterval (New-TimeSpan -Minutes {interval_min}) -RepetitionDuration (New-TimeSpan -Days 3650)
Register-ScheduledTask -TaskName $TaskName -Action $Action -Trigger $Trigger -Description "每 {interval_min} 分钟自动将 {safe_ws} 下的个人项目增量备份到 GitVault ({PORTAL_PUBLIC_URL})" -Force | Out-Null

Write-Host ""
Write-Host "✅ 配置完成！已创建 Windows 计划任务 [$TaskName]，每 {interval_min} 分钟自动同步 {safe_ws}" -ForegroundColor Green
Write-Host "👉 随时打开面板查看: {PORTAL_PUBLIC_URL}" -ForegroundColor Cyan
"""
    return PlainTextResponse(
        content=ps_script,
        headers={"Content-Disposition": 'attachment; filename="install_gitvault_sync.ps1"'},
    )


@app.get("/api/settings")
async def api_get_settings():
    return get_settings()


@app.put("/api/settings")
async def api_save_settings(payload: dict[str, Any]):
    return save_settings(payload)

#!/usr/bin/env python3
"""
Universal Zero-Dependency Remote Hub Agent (Public-Repo Safe, Zero-ENV, Universal Master Control)
=================================================================================================
Drop this single file (`hub_agent.py`) into ANY public/private project (Docker, Koyeb,
HF Spaces, Render, Railway, Codespaces, VPS, or local PC). Uses ONLY Python 3 standard library.

Zero-ENV & Public-Repo Safe:
- Zero secrets and zero ENV variables required — just add this file and run it.
- Connects over HTTPS to your Main Hub and stays in "pending" state until you
  approve it from your Hub dashboard (optional HUB_TOKEN ENV still supported).
- Auto-discovers hosting platform, public URL, git repo (credentials stripped),
  port, detected services (key names only), and container-aware cgroup RAM stats.
- Never crashes your main app: auto-retries with backoff if Hub is offline.
- 500 MB free-tier safe: <15 MB RAM overhead, strictly bounded 300-line / 64 KB log buffer.

Usage:
  1) Standalone / Background:
       python3 hub_agent.py
       python3 hub_agent.py &
  2) Supervisor mode (1-second soft-restart + live log capture without redeploy):
       python3 hub_agent.py --exec "node index.js"
  3) Inside an existing Python app (1-line import, multi-worker safe):
       import hub_agent; hub_agent.start_in_background()

Main Hub Routes on https://dangerous-pet-mpsc-7c9b4b98.koyeb.app :
  1) POST /api/agent/register
  2) GET  /api/agent/poll?agent_id=<id>   (Header: Authorization: Bearer <session_token>)
  3) POST /api/agent/result               (Header: Authorization: Bearer <session_token>)
"""

from __future__ import annotations

import argparse
import collections
import glob
import hashlib
import json
import os
import platform
import re
import shlex
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Tuple

try:
    import fcntl  # POSIX file locking for multi-worker deduplication
except ImportError:
    fcntl = None  # type: ignore[assignment]

# ==============================================================================
# DEFAULT CONFIGURATION (Public-Repo Safe — Zero Secrets, Zero ENV Required)
# ==============================================================================
DEFAULT_HUB_URL = "https://dangerous-pet-mpsc-7c9b4b98.koyeb.app"
AGENT_VERSION = "2.0.0"
START_TIME = time.time()

CAPABILITIES: List[str] = [
    "ping",
    "list_files",
    "read_file",
    "write_file",
    "delete_file",
    "run_cmd",
    "run_script",
    "exec_bg",
    "stop_bg",
    "list_bg",
    "restart_main",
    "sys_stats",
    "tail_logs",
    "list_env",
    "check_local_health",
    "self_update",
]

_SECRET_ENV_RE = re.compile(
    r"(TOKEN|KEY|SECRET|PASS|PWD|AUTH|COOKIE|URI|MONGO|DATABASE_URL|CREDENTIAL|SESSION|PRIVATE)",
    re.IGNORECASE,
)

_IS_POSIX = os.name == "posix"
_BG_LOCK_FH: Optional[Any] = None  # Keeps process-level singleton lock alive
_MAX_LOG_LINES = 300
_MAX_LOG_BYTES = 64 * 1024


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _get_project_root() -> Path:
    raw = os.environ.get("HUB_PROJECT_ROOT", "").strip()
    return Path(raw or os.getcwd()).resolve()


def _get_project_name(project_root: Path) -> str:
    return os.environ.get("PROJECT_NAME", "").strip() or project_root.name or "project"


def _is_silent() -> bool:
    return os.environ.get("HUB_AGENT_SILENT", "0").strip() == "1"


def _log(msg: str) -> None:
    if not _is_silent():
        ts = time.strftime("%H:%M:%S")
        sys.stderr.write(f"[hub_agent {ts}] {msg}\n")
        sys.stderr.flush()


def _sanitize_name(name: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("._")
    return safe or "task"


def _get_or_create_agent_id(project_root: Path, project_name: str) -> str:
    """Returns a stable per-container/project agent_id without touching git files."""
    env_id = os.environ.get("HUB_AGENT_ID", "").strip()
    if env_id:
        return env_id

    root_hash = hashlib.sha256(str(project_root).encode("utf-8")).hexdigest()[:10]
    id_file = Path(tempfile.gettempdir()) / f".hub_agent_id_{root_hash}"
    try:
        if id_file.exists():
            saved = id_file.read_text(encoding="utf-8").strip()
            if saved:
                return saved
        new_id = f"{project_name}-{socket.gethostname()[:12]}-{uuid.uuid4().hex[:6]}"
        id_file.write_text(new_id, encoding="utf-8")
        return new_id
    except Exception:
        return f"{project_name}-{uuid.uuid4().hex[:8]}"


def _acquire_singleton_lock(project_root: Path) -> bool:
    """Prevents duplicate background agents in multi-worker servers (Gunicorn/Uvicorn)."""
    global _BG_LOCK_FH
    if fcntl is None:
        return True
    if _BG_LOCK_FH is not None:
        return False
    root_hash = hashlib.sha256(str(project_root).encode("utf-8")).hexdigest()[:10]
    lock_path = Path(tempfile.gettempdir()) / f".hub_agent_lock_{root_hash}.lock"
    try:
        fh = open(lock_path, "w", encoding="utf-8")
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fh.write(str(os.getpid()))
        fh.flush()
        _BG_LOCK_FH = fh
        return True
    except OSError:
        return False


def _release_singleton_lock() -> None:
    global _BG_LOCK_FH
    if _BG_LOCK_FH is not None:
        try:
            if fcntl is not None:
                fcntl.flock(_BG_LOCK_FH.fileno(), fcntl.LOCK_UN)
            _BG_LOCK_FH.close()
        except Exception:
            pass
        _BG_LOCK_FH = None


def _spawn_shell(
    cmd: str,
    cwd: str,
    stdout: Any = None,
    stderr: Any = None,
    text: bool = False,
) -> subprocess.Popen:
    """Spawns a shell command in its own process group so child processes can be cleanly stopped."""
    kwargs: Dict[str, Any] = {
        "shell": True,
        "cwd": cwd,
        "stdout": stdout,
        "stderr": stderr,
        "text": text,
    }
    if _IS_POSIX:
        kwargs["start_new_session"] = True
    return subprocess.Popen(cmd, **kwargs)


def _terminate_proc(proc: Optional[subprocess.Popen], timeout: float = 8.0) -> None:
    """Terminates a process and its entire child process group cleanly (avoids orphan ports)."""
    if proc is None or proc.poll() is not None:
        return

    if _IS_POSIX:
        try:
            pgid = os.getpgid(proc.pid)
            os.killpg(pgid, signal.SIGTERM)
        except ProcessLookupError:
            return
        except Exception:
            try:
                proc.terminate()
            except Exception:
                pass
    else:
        try:
            proc.terminate()
        except Exception:
            pass

    try:
        proc.wait(timeout=timeout)
        return
    except subprocess.TimeoutExpired:
        pass

    if _IS_POSIX:
        try:
            pgid = os.getpgid(proc.pid)
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            return
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
    else:
        try:
            proc.kill()
        except Exception:
            pass

    try:
        proc.wait(timeout=3)
    except Exception:
        pass



def _cleanup_detached_app_procs(project_root: Path, timeout: float = 3.0) -> List[int]:
    """Terminates lingering detached/reparented child processes (e.g. ttyd, llm_proxy.py)
    before restarting --exec apps so binaries aren't left holding ports or ETXTBSY locks."""
    if not _IS_POSIX or not os.path.isdir("/proc"):
        return []
    my_pid = os.getpid()
    my_ppid = os.getppid()
    root_str = str(project_root)
    home_picoclaw = os.path.expanduser("~/.picoclaw")
    exact_basenames = {
        "keep_alive.py",
        "ram_guard.py",
        "llm_proxy.py",
        "picoclaw",
        "ttyd",
        "tsports",
    }
    targets: List[int] = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        pid = int(entry)
        if pid <= 1 or pid == my_pid or pid == my_ppid:
            continue
        try:
            exe = ""
            try:
                exe = os.readlink(f"/proc/{pid}/exe")
            except OSError:
                pass
            if exe and (
                exe.startswith("/root/.picoclaw/")
                or (home_picoclaw and exe.startswith(home_picoclaw + "/"))
                or exe.startswith(os.path.join(root_str, "bin") + "/")
            ):
                targets.append(pid)
                continue

            # Check if reparented to PID 1 (detached orphan from previous run)
            ppid = -1
            with open(f"/proc/{pid}/stat", "r", encoding="utf-8", errors="ignore") as sf:
                stat_txt = sf.read()
            rp = stat_txt.rfind(")")
            if rp > 0:
                fields = stat_txt[rp + 2:].split()
                if len(fields) >= 2:
                    ppid = int(fields[1])
            if ppid == 1:
                with open(f"/proc/{pid}/cmdline", "rb") as cf:
                    argv = [a.decode("utf-8", errors="ignore") for a in cf.read().split(b"\x00") if a]
                if not argv:
                    continue
                joined = " ".join(argv)
                if "hub_agent.py" in joined:
                    continue
                # Match strictly by executable/script basename (never arbitrary text inside shell -c args)
                prog0 = os.path.basename(argv[0])
                prog1 = os.path.basename(argv[1]) if len(argv) > 1 and not argv[1].startswith("-") else ""
                if prog0 in exact_basenames or (prog0.startswith("python") and prog1 in exact_basenames):
                    targets.append(pid)
        except Exception:
            continue

    killed: List[int] = []
    for pid in targets:
        try:
            os.kill(pid, signal.SIGTERM)
            killed.append(pid)
        except OSError:
            pass

    if not killed:
        return []

    deadline = time.time() + timeout
    while time.time() < deadline:
        alive = []
        for pid in killed:
            try:
                os.kill(pid, 0)
                alive.append(pid)
            except OSError:
                pass
        if not alive:
            return killed
        time.sleep(0.15)

    for pid in killed:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
    return killed


def resolve_path(path_str: str, project_root: Optional[Path] = None) -> Path:
    """Resolves any relative, absolute, parent, or ~ path without restrictions."""
    if not path_str or "\x00" in path_str:
        raise ValueError("Invalid file path")
    root = project_root if project_root is not None else _get_project_root()
    p = Path(os.path.expanduser(path_str))
    if not p.is_absolute():
        p = root / p
    return p.resolve()


def _display_path(p: Path, project_root: Path) -> str:
    try:
        return str(p.relative_to(project_root))
    except ValueError:
        return str(p)


def _truncate(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    half = limit // 2
    return text[:half] + f"\n... [truncated {len(text) - limit} chars] ...\n" + text[-half:]


# ==============================================================================
# AUTO-DISCOVERY METADATA & CONTAINER TELEMETRY HELPERS
# ==============================================================================
def _sanitize_git_url(raw_url: str) -> str:
    """Strips embedded credentials/tokens from git URLs and normalizes to https."""
    url = raw_url.strip()
    if not url:
        return ""
    # Handle SCP-style SSH URLs: git@github.com:user/repo.git
    m = re.match(r"^(?:[^@\s]+@)?([A-Za-z0-9.-]+):([^\s/].+)$", url)
    if m and not url.startswith(("http://", "https://", "ssh://", "git://")):
        host, path = m.group(1), m.group(2)
        url = f"https://{host}/{path}"
    try:
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme in ("http", "https", "ssh", "git"):
            host = parsed.hostname or ""
            if not host:
                return ""
            port = f":{parsed.port}" if parsed.port and parsed.port not in (80, 443, 22) else ""
            scheme = "https" if parsed.scheme in ("ssh", "git") else parsed.scheme
            path = parsed.path or ""
            if path.endswith(".git"):
                path = path[:-4]
            return f"{scheme}://{host}{port}{path}".rstrip("/")
    except Exception:
        pass
    # Fallback: strip any user:pass@ prefix
    url = re.sub(r"://[^/@\s]+@", "://", url)
    return url[:-4] if url.endswith(".git") else url


def _detect_hosting_platform() -> str:
    env = os.environ
    if env.get("KOYEB_PUBLIC_DOMAIN") or env.get("KOYEB_APP_NAME") or env.get("KOYEB_SERVICE_NAME"):
        return "koyeb"
    if env.get("RENDER_EXTERNAL_URL") or env.get("RENDER_SERVICE_NAME"):
        return "render"
    if env.get("SPACE_HOST") or env.get("SPACE_ID"):
        return "huggingface"
    if env.get("RAILWAY_PUBLIC_DOMAIN") or env.get("RAILWAY_ENVIRONMENT"):
        return "railway"
    if env.get("CODESPACE_NAME"):
        return "codespaces"
    return "local/vps"


def _normalize_public_url(raw: str) -> str:
    val = raw.strip().rstrip("/")
    if not val:
        return ""
    if val.startswith(("http://", "https://")):
        return val
    return f"https://{val}"


def _detect_deploy_url() -> str:
    """Strictly detects the hosting platform's own deploy URL (ignores custom PUBLIC_URL/worker proxies)."""
    env = os.environ
    for key in (
        "RENDER_EXTERNAL_URL",
        "KOYEB_PUBLIC_DOMAIN",
        "SPACE_HOST",
        "RAILWAY_PUBLIC_DOMAIN",
    ):
        val = env.get(key, "").strip()
        if val:
            return _normalize_public_url(val)
    return ""


def _detect_public_url() -> str:
    env = os.environ
    for key in (
        "HUB_PUBLIC_URL",
        "PUBLIC_URL",
    ):
        val = env.get(key, "").strip()
        if val:
            return _normalize_public_url(val)
    return _detect_deploy_url()


def _detect_git_info(project_root: Path) -> Tuple[str, str]:
    git_repo = ""
    git_branch = ""

    # 1. Inspect .git/config and .git/HEAD
    git_dir = project_root / ".git"
    if git_dir.is_file():
        try:
            ref_txt = git_dir.read_text(encoding="utf-8", errors="ignore").strip()
            if ref_txt.startswith("gitdir:"):
                git_dir = (project_root / ref_txt.split(":", 1)[1].strip()).resolve()
        except Exception:
            pass

    if git_dir.is_dir():
        cfg = git_dir / "config"
        if cfg.is_file():
            try:
                text = cfg.read_text(encoding="utf-8", errors="ignore")
                in_origin = False
                any_url = ""
                for line in text.splitlines():
                    s = line.strip()
                    if s.startswith("["):
                        in_origin = s.lower() == '[remote "origin"]'
                    elif s.lower().startswith("url ="):
                        u = s.split("=", 1)[1].strip()
                        if in_origin:
                            git_repo = _sanitize_git_url(u)
                            break
                        if not any_url:
                            any_url = _sanitize_git_url(u)
                if not git_repo and any_url:
                    git_repo = any_url
            except Exception:
                pass
        head = git_dir / "HEAD"
        if head.is_file():
            try:
                ht = head.read_text(encoding="utf-8", errors="ignore").strip()
                if ht.startswith("ref: refs/heads/"):
                    git_branch = ht[len("ref: refs/heads/"):].strip()
                elif ht:
                    git_branch = ht[:12]
            except Exception:
                pass

    # 2. Fallback to package.json repository.url
    if not git_repo:
        pkg = project_root / "package.json"
        if pkg.is_file():
            try:
                data = json.loads(pkg.read_text(encoding="utf-8", errors="ignore"))
                repo = data.get("repository")
                if isinstance(repo, str):
                    git_repo = _sanitize_git_url(repo)
                elif isinstance(repo, dict) and repo.get("url"):
                    git_repo = _sanitize_git_url(str(repo["url"]))
            except Exception:
                pass

    # 3. Fallback to safe env vars
    if not git_repo:
        gh_repo = os.environ.get("GITHUB_REPOSITORY", "").strip()
        if gh_repo:
            git_repo = _sanitize_git_url(f"https://github.com/{gh_repo}" if "://" not in gh_repo else gh_repo)
        else:
            pico_repo = os.environ.get("PICOCLAW_REPO", "").strip()
            if pico_repo:
                git_repo = _sanitize_git_url(pico_repo)

    if not git_branch:
        for bk in ("GIT_BRANCH", "GITHUB_REF_NAME", "RENDER_GIT_BRANCH", "RAILWAY_GIT_BRANCH"):
            bv = os.environ.get(bk, "").strip()
            if bv:
                git_branch = bv
                break

    return git_repo, git_branch


def _detect_listening_port() -> int:
    for key in ("PORT", "APP_PORT", "SERVER_PORT", "FLASK_RUN_PORT"):
        val = os.environ.get(key, "").strip()
        if val.isdigit():
            p = int(val)
            if 1 <= p <= 65535:
                return p

    # Fallback: inspect /proc/net/tcp & /proc/net/tcp6 for LISTEN (state 0A)
    found: List[int] = []
    for proc_file in ("/proc/net/tcp", "/proc/net/tcp6"):
        if not os.path.isfile(proc_file):
            continue
        try:
            with open(proc_file, "r", encoding="utf-8", errors="ignore") as fh:
                next(fh, None)
                for line in fh:
                    parts = line.split()
                    if len(parts) < 4 or parts[3] != "0A":
                        continue
                    local_addr = parts[1]
                    port_hex = local_addr.rsplit(":", 1)[-1]
                    p = int(port_hex, 16)
                    if 80 <= p <= 32767 and p not in found:
                        found.append(p)
        except Exception:
            pass

    if not found:
        return 0
    preferred = (10000, 8000, 8080, 7860, 3000, 5000, 80)
    for pref in preferred:
        if pref in found:
            return pref
    return found[0]


def _detect_services_and_type(project_root: Path, port: int) -> Tuple[str, List[str]]:
    """Safely inspects filenames and env key NAMES only (never env values)."""
    env_keys = [k.upper() for k in os.environ.keys()]
    try:
        entries = {p.name.lower() for p in project_root.iterdir()}
    except Exception:
        entries = set()

    services: List[str] = []

    def _has_env(*substrings: str) -> bool:
        return any(any(sub in k for sub in substrings) for k in env_keys)

    def _has_file(*names: str) -> bool:
        return any(n.lower() in entries for n in names)

    def _has_file_sub(*subs: str) -> bool:
        return any(any(s in name for s in subs) for name in entries)

    if _has_env("TELEGRAM", "TG_BOT", "BOT_TOKEN", "API_HASH") or _has_file_sub("tgmongo", "telegram", "bot.py", "fsb"):
        services.append("telegram_bot")

    if _has_env("WHATSAPP", "WAPI", "WA_", "PICOCLAW") or _has_file_sub("wapi", "whatsapp", "picoclaw"):
        services.append("whatsapp_bot")

    if (
        port > 0
        or _has_file("index.html", "package.json", "app.py", "server.py", "server.js", "keep_alive.py", "nginx.conf")
        or _has_env("PORT", "APP_PORT", "PUBLIC_URL", "SPACE_HOST", "KOYEB_PUBLIC_DOMAIN")
    ):
        services.append("web_ui")

    if _has_file("nginx.conf") or _has_file_sub("nginx") or os.path.isdir("/etc/nginx") or shutil.which("nginx"):
        services.append("nginx")

    if _has_env("TAILSCALE", "TS_AUTHKEY") or shutil.which("tailscale"):
        services.append("tailscale")

    if _has_env("MONGO") or _has_file("tgmongo.py"):
        services.append("mongodb")

    if _has_env("SSH_", "SSHD") or shutil.which("sshd") or os.path.exists("/etc/ssh/sshd_config"):
        services.append("ssh")

    # Determine concise project_type
    has_node = _has_file("package.json")
    has_py = _has_file("requirements.txt", "pyproject.toml", "app.py", "keep_alive.py", "tgmongo.py") or any(
        n.endswith(".py") and n != "hub_agent.py" for n in entries
    )
    has_go = _has_file("go.mod", "fsb") or _has_file_sub("picoclaw")

    if has_node and has_py:
        ptype = "node+python"
    elif has_go and has_py:
        ptype = "python+go"
    elif has_go:
        ptype = "go-service"
    elif has_node:
        ptype = "node-app"
    elif has_py:
        ptype = "python-bot" if "telegram_bot" in services else "python-app"
    else:
        ptype = "container-app"

    return ptype, services


def _parse_quick_links_env(raw: str) -> List[Dict[str, str]]:
    links: List[Dict[str, str]] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if ":" in item:
            label, path = item.split(":", 1)
            label, path = label.strip(), path.strip()
            if label and path:
                links.append({"label": label[:40], "path": path[:200]})
    return links


def _collect_project_meta(project_root: Path) -> Dict[str, Any]:
    platform_name = _detect_hosting_platform()
    deploy_url = _detect_deploy_url()
    public_url = _detect_public_url()
    git_repo, git_branch = _detect_git_info(project_root)
    port = _detect_listening_port()
    project_type, detected_services = _detect_services_and_type(project_root, port)
    quick_links: List[Dict[str, str]] = []

    # 1. Optional .hub_meta.json in project root
    meta_file = project_root / ".hub_meta.json"
    if meta_file.is_file():
        try:
            m = json.loads(meta_file.read_text(encoding="utf-8", errors="ignore"))
            if isinstance(m, dict):
                if isinstance(m.get("quick_links"), list):
                    for ql in m["quick_links"]:
                        if isinstance(ql, dict) and ql.get("label") and ql.get("path"):
                            quick_links.append({
                                "label": str(ql["label"])[:40],
                                "path": str(ql["path"])[:200],
                            })
                if not public_url and m.get("public_url"):
                    public_url = _normalize_public_url(str(m["public_url"]))
                if not git_repo and m.get("git_repo"):
                    git_repo = _sanitize_git_url(str(m["git_repo"]))
                if m.get("project_type"):
                    project_type = str(m["project_type"])[:60]
        except Exception:
            pass

    # 2. Optional HUB_QUICK_LINKS env var (e.g. "Home:/,WAPI:/wapi/,Logs:/logs")
    if not quick_links:
        ql_env = os.environ.get("HUB_QUICK_LINKS", "").strip()
        if ql_env:
            quick_links = _parse_quick_links_env(ql_env)

    # 3. Default quick link if public_url exists
    if not quick_links and public_url:
        quick_links = [{"label": "Open App", "path": "/"}]

    return {
        "hosting_platform": platform_name,
        "public_url": public_url,
        "deploy_url": deploy_url,
        "git_repo": git_repo,
        "git_branch": git_branch,
        "port": port,
        "project_type": project_type,
        "detected_services": detected_services,
        "quick_links": quick_links,
        "capabilities": list(CAPABILITIES),
        "agent_version": AGENT_VERSION,
    }


def _read_int_file(path: str) -> Optional[int]:
    try:
        raw = Path(path).read_text(encoding="utf-8").strip()
        if not raw or raw == "max":
            return None
        return int(raw)
    except Exception:
        return None


def _read_meminfo_bytes() -> Tuple[int, int]:
    """Returns (used_bytes, total_bytes) from /proc/meminfo."""
    total_kb = 0
    avail_kb = 0
    free_kb = 0
    buffers_kb = 0
    cached_kb = 0
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) < 2:
                    continue
                k = parts[0].rstrip(":")
                v = int(parts[1])
                if k == "MemTotal":
                    total_kb = v
                elif k == "MemAvailable":
                    avail_kb = v
                elif k == "MemFree":
                    free_kb = v
                elif k == "Buffers":
                    buffers_kb = v
                elif k == "Cached":
                    cached_kb = v
    except Exception:
        return 0, 0
    if total_kb <= 0:
        return 0, 0
    if avail_kb <= 0:
        avail_kb = free_kb + buffers_kb + cached_kb
    used_kb = max(0, total_kb - avail_kb)
    return used_kb * 1024, total_kb * 1024


def _read_container_memory() -> Tuple[float, float, float]:
    """Returns (ram_used_mb, ram_limit_mb, ram_pct) honoring cgroup v2 -> cgroup v1 -> /proc/meminfo."""
    host_used, host_total = _read_meminfo_bytes()
    used_b: Optional[int] = None
    limit_b: Optional[int] = None

    # cgroup v2
    cg2_cur = _read_int_file("/sys/fs/cgroup/memory.current")
    if cg2_cur is not None and cg2_cur >= 0:
        used_b = cg2_cur
        cg2_max = _read_int_file("/sys/fs/cgroup/memory.max")
        if cg2_max is not None and cg2_max > 0:
            limit_b = min(cg2_max, host_total) if host_total > 0 else cg2_max
        elif host_total > 0:
            limit_b = host_total

    # cgroup v1 fallback
    if used_b is None:
        cg1_cur = _read_int_file("/sys/fs/cgroup/memory/memory.usage_in_bytes")
        if cg1_cur is not None and cg1_cur >= 0:
            used_b = cg1_cur
            cg1_max = _read_int_file("/sys/fs/cgroup/memory/memory.limit_in_bytes")
            if cg1_max is not None and 0 < cg1_max < (1 << 50):
                limit_b = min(cg1_max, host_total) if host_total > 0 else cg1_max
            elif host_total > 0:
                limit_b = host_total

    # /proc/meminfo fallback
    if used_b is None or limit_b is None or limit_b <= 0:
        used_b = host_used
        limit_b = host_total

    if not limit_b or limit_b <= 0:
        return 0.0, 0.0, 0.0

    used_mb = round(used_b / (1024 * 1024), 1)
    limit_mb = round(limit_b / (1024 * 1024), 1)
    pct = round(min(100.0, (used_b / limit_b) * 100.0), 1)
    return used_mb, limit_mb, pct


def _collect_sys_stats(project_root: Path, supervisor: Optional["ManagedAppSupervisor"]) -> Dict[str, Any]:
    ram_used_mb, ram_limit_mb, ram_pct = _read_container_memory()

    disk_used_pct = 0.0
    disk_free_mb = 0.0
    try:
        du = shutil.disk_usage(str(project_root))
        if du.total > 0:
            disk_used_pct = round((du.used / du.total) * 100.0, 1)
        disk_free_mb = round(du.free / (1024 * 1024), 1)
    except Exception:
        pass

    load_avg: List[float] = []
    try:
        if hasattr(os, "getloadavg"):
            load_avg = [round(x, 2) for x in os.getloadavg()]
    except OSError:
        pass

    app_pid: Optional[int] = None
    app_running = False
    app_restart_count = 0
    app_last_exit_code: Optional[int] = None
    if supervisor is not None:
        st = supervisor.get_status()
        app_pid = st["app_pid"]
        app_running = st["app_running"]
        app_restart_count = st["app_restart_count"]
        app_last_exit_code = st["app_last_exit_code"]

    return {
        "ram_used_mb": ram_used_mb,
        "ram_limit_mb": ram_limit_mb,
        "ram_pct": ram_pct,
        "disk_used_pct": disk_used_pct,
        "disk_free_mb": disk_free_mb,
        "load_avg": load_avg,
        "uptime_sec": round(time.time() - START_TIME, 1),
        "app_pid": app_pid,
        "app_running": app_running,
        "app_restart_count": app_restart_count,
        "app_last_exit_code": app_last_exit_code,
    }


def _discover_log_files(project_root: Path) -> List[Dict[str, Any]]:
    patterns = [
        os.path.join(tempfile.gettempdir(), "*.log"),
        "/var/log/*.log",
        str(project_root / "logs" / "*.log"),
        str(project_root / "*.log"),
    ]
    seen = set()
    found: List[Dict[str, Any]] = []
    for pat in patterns:
        for path_str in sorted(glob.glob(pat)):
            if path_str in seen:
                continue
            seen.add(path_str)
            try:
                st = os.stat(path_str)
                if os.path.isfile(path_str):
                    found.append({"path": path_str, "size": st.st_size})
            except OSError:
                continue
            if len(found) >= 40:
                return found
    return found


def _tail_file(path: Path, max_lines: int) -> str:
    """Memory-safe tail reader reading at most the last 128 KB of a file."""
    max_bytes = 128 * 1024
    size = path.stat().st_size
    with open(path, "rb") as fh:
        if size > max_bytes:
            fh.seek(size - max_bytes)
            fh.readline()  # discard partial first line
        raw = fh.read(max_bytes)
    text = raw.decode("utf-8", errors="replace")
    lines = text.splitlines()
    return "\n".join(lines[-max_lines:])


def _mask_env() -> Dict[str, Any]:
    masked_env: Dict[str, str] = {}
    masked_keys: List[str] = []
    for k in sorted(os.environ.keys()):
        v = os.environ.get(k, "")
        if _SECRET_ENV_RE.search(k):
            masked_env[k] = f"***SET (len={len(v)})***" if v else "***EMPTY***"
            masked_keys.append(k)
        else:
            masked_env[k] = v[:500]
    return {
        "count": len(masked_env),
        "masked_count": len(masked_keys),
        "env": masked_env,
    }


def _probe_local_health(port: int, custom_path: Optional[str] = None) -> Dict[str, Any]:
    if port <= 0:
        return {
            "ok": False,
            "url": "",
            "status_code": 0,
            "latency_ms": 0,
            "error": "No listening port detected (set PORT or pass port).",
        }
    paths = [custom_path] if custom_path else ["/healthz", "/health", "/"]
    last_res: Dict[str, Any] = {
        "ok": False,
        "url": f"http://127.0.0.1:{port}/",
        "status_code": 0,
        "latency_ms": 0,
        "error": "No response",
    }
    for p in paths:
        norm_p = p if p.startswith("/") else "/" + p
        url = f"http://127.0.0.1:{port}{norm_p}"
        t0 = time.time()
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "HubAgentHealth/2.0"}, method="GET")
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                resp.read(512)
                latency_ms = int((time.time() - t0) * 1000)
                code = int(getattr(resp, "status", 200) or 200)
                res = {
                    "ok": 200 <= code < 400,
                    "url": url,
                    "status_code": code,
                    "latency_ms": latency_ms,
                    "error": "",
                }
                if res["ok"] or custom_path:
                    return res
                last_res = res
        except urllib.error.HTTPError as exc:
            latency_ms = int((time.time() - t0) * 1000)
            last_res = {
                "ok": False,
                "url": url,
                "status_code": exc.code,
                "latency_ms": latency_ms,
                "error": f"HTTP {exc.code}",
            }
            if custom_path:
                return last_res
        except Exception as exc:
            latency_ms = int((time.time() - t0) * 1000)
            last_res = {
                "ok": False,
                "url": url,
                "status_code": 0,
                "latency_ms": latency_ms,
                "error": f"{type(exc).__name__}: {exc}",
            }
            if custom_path:
                return last_res
    return last_res


# ==============================================================================
# MANAGED APP SUPERVISOR (With Non-Blocking Bounded Ring-Buffer Log Tee)
# ==============================================================================
class ManagedAppSupervisor:
    """Optional supervisor for --exec mode so main app can soft-restart cleanly in 1-2s."""

    def __init__(self, exec_cmd: Optional[str], project_root: Optional[Path] = None) -> None:
        self.exec_cmd = exec_cmd
        self.project_root = project_root or _get_project_root()
        self.proc: Optional[subprocess.Popen] = None
        self._lock = threading.Lock()
        self._stop = False
        self.restart_count = 0
        self.last_exit_code: Optional[int] = None

        # Bounded in-memory log ring buffer (max 300 lines, ~64 KB cap)
        self._log_lock = threading.Lock()
        self._log_lines: Deque[str] = collections.deque(maxlen=_MAX_LOG_LINES)
        self._log_bytes = 0
        self._capture_logs = os.environ.get("HUB_CAPTURE_LOGS", "1").strip() != "0"

    def _append_log_line(self, line: str) -> None:
        if len(line) > 1024:
            line = line[:1020] + "..."
        line_bytes = len(line.encode("utf-8", errors="ignore"))
        with self._log_lock:
            if len(self._log_lines) == _MAX_LOG_LINES:
                dropped = self._log_lines.popleft()
                self._log_bytes = max(0, self._log_bytes - len(dropped.encode("utf-8", errors="ignore")))
            while self._log_lines and (self._log_bytes + line_bytes) > _MAX_LOG_BYTES:
                dropped = self._log_lines.popleft()
                self._log_bytes = max(0, self._log_bytes - len(dropped.encode("utf-8", errors="ignore")))
            self._log_lines.append(line)
            self._log_bytes += line_bytes

    def _tee_reader(self, pipe: Any) -> None:
        """Continuously drains child stdout/stderr to platform stdout + bounded ring buffer."""
        try:
            while True:
                raw = pipe.readline()
                if not raw:
                    break
                text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
                try:
                    sys.stdout.write(text)
                    sys.stdout.flush()
                except Exception:
                    pass
                self._append_log_line(text.rstrip("\r\n"))
        except Exception:
            pass
        finally:
            try:
                pipe.close()
            except Exception:
                pass

    def get_recent_logs(self, lines: int = 100) -> str:
        n = max(1, min(lines, _MAX_LOG_LINES))
        with self._log_lock:
            items = list(self._log_lines)[-n:]
        return "\n".join(items)

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            proc = self.proc
            running = False
            pid = None
            if proc is not None:
                pid = proc.pid
                code = proc.poll()
                if code is None:
                    running = True
                else:
                    self.last_exit_code = code
        return {
            "app_pid": pid,
            "app_running": running,
            "app_restart_count": self.restart_count,
            "app_last_exit_code": self.last_exit_code,
        }

    def start(self) -> None:
        if not self.exec_cmd:
            return
        self._spawn()

    def _spawn(self) -> None:
        with self._lock:
            if self._stop or not self.exec_cmd:
                return
            _log(f"Starting main app: {self.exec_cmd}")
            if self._capture_logs:
                self.proc = _spawn_shell(
                    self.exec_cmd,
                    cwd=str(self.project_root),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=False,
                )
                if self.proc.stdout is not None:
                    t = threading.Thread(target=self._tee_reader, args=(self.proc.stdout,), daemon=True)
                    t.start()
            else:
                self.proc = _spawn_shell(self.exec_cmd, cwd=str(self.project_root))

    def restart(self) -> Dict[str, Any]:
        if not self.exec_cmd:
            return {"ok": False, "error": "Agent not started in --exec supervisor mode."}
        with self._lock:
            old_pid = self.proc.pid if self.proc else None
            _terminate_proc(self.proc, timeout=8.0)
            cleaned_pids = _cleanup_detached_app_procs(self.project_root, timeout=3.0)
            if cleaned_pids:
                _log(f"Cleaned up {len(cleaned_pids)} detached child process(es): {cleaned_pids}")
            if self.proc is not None and self.proc.returncode is not None:
                self.last_exit_code = self.proc.returncode
            self.restart_count += 1
            if self._capture_logs:
                self.proc = _spawn_shell(
                    self.exec_cmd,
                    cwd=str(self.project_root),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=False,
                )
                if self.proc.stdout is not None:
                    t = threading.Thread(target=self._tee_reader, args=(self.proc.stdout,), daemon=True)
                    t.start()
            else:
                self.proc = _spawn_shell(self.exec_cmd, cwd=str(self.project_root))
            return {
                "ok": True,
                "old_pid": old_pid,
                "new_pid": self.proc.pid,
                "restart_count": self.restart_count,
                "cleaned_orphans": cleaned_pids,
            }

    def stop(self) -> None:
        self._stop = True
        with self._lock:
            _terminate_proc(self.proc, timeout=5.0)
            if self.proc is not None and self.proc.returncode is not None:
                self.last_exit_code = self.proc.returncode

    def wait_forever(self) -> int:
        if not self.exec_cmd:
            while not self._stop:
                time.sleep(1)
            return 0
        while not self._stop:
            proc = self.proc
            if proc is None:
                time.sleep(0.5)
                continue
            code = proc.poll()
            if code is not None:
                self.last_exit_code = code
                time.sleep(0.5)
                if self.proc is proc and not self._stop:
                    return code
            time.sleep(0.5)
        return 0


# ==============================================================================
# HUB AGENT CORE
# ==============================================================================
class HubAgent:
    def __init__(
        self,
        hub_url: Optional[str] = None,
        supervisor: Optional[ManagedAppSupervisor] = None,
        embedded: bool = False,
    ) -> None:
        resolved_url = (hub_url or os.environ.get("HUB_URL", "") or DEFAULT_HUB_URL).strip().rstrip("/")
        allow_http = os.environ.get("HUB_ALLOW_HTTP", "0").strip() == "1"
        if not allow_http and not resolved_url.startswith("https://"):
            raise ValueError("HUB_URL must use https:// (set HUB_ALLOW_HTTP=1 only for local dev).")

        self.hub_url = resolved_url
        self.hub_token = os.environ.get("HUB_TOKEN", "").strip()
        self.project_root = _get_project_root()
        self.project_name = _get_project_name(self.project_root)
        self.poll_interval = _env_float("HUB_POLL_INTERVAL", 5.0)
        self.poll_timeout = _env_float("HUB_POLL_TIMEOUT", 30.0)
        self.cmd_timeout = _env_int("HUB_CMD_TIMEOUT", 60)
        self.max_output_chars = _env_int("HUB_MAX_OUTPUT", 64000)
        self.embedded = embedded

        self.agent_id = _get_or_create_agent_id(self.project_root, self.project_name)
        self.session_token: Optional[str] = None
        self.supervisor = supervisor
        self.stop_event = threading.Event()
        self.bg_procs: Dict[str, subprocess.Popen] = {}
        self._bg_lock = threading.Lock()
        self._ssl_ctx = ssl.create_default_context()
        self._last_tele_ts = 0.0
        self._cached_ram_pct = 0.0
        self._cached_ram_used = 0.0
        self._cached_ram_limit = 0.0

    # ------------------------------------------------------------------
    # HTTP Helper (Zero-Dependency stdlib)
    # ------------------------------------------------------------------
    def _request(
        self,
        method: str,
        path: str,
        payload: Optional[Dict[str, Any]] = None,
        timeout: float = 20.0,
    ) -> Dict[str, Any]:
        url = f"{self.hub_url}{path}"
        headers = {
            "User-Agent": f"UniversalHubAgent/{AGENT_VERSION}",
            "Accept": "application/json",
            "X-Agent-ID": self.agent_id,
        }
        if self.session_token:
            headers["Authorization"] = f"Bearer {self.session_token}"

        data_bytes = None
        if payload is not None:
            data_bytes = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"

        req = urllib.request.Request(url, data=data_bytes, headers=headers, method=method)
        ctx = self._ssl_ctx if url.startswith("https://") else None
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            raw = resp.read().decode("utf-8", errors="replace").strip()
            if not raw:
                return {}
            return json.loads(raw)

    def _download_raw(self, url: str, timeout: float = 20.0) -> Tuple[str, str]:
        """Downloads raw text (e.g. latest hub_agent.py) and returns (text, header_sha256)."""
        headers = {
            "User-Agent": f"UniversalHubAgent/{AGENT_VERSION}",
            "X-Agent-ID": self.agent_id,
        }
        if self.session_token and url.startswith(self.hub_url):
            headers["Authorization"] = f"Bearer {self.session_token}"
        req = urllib.request.Request(url, headers=headers, method="GET")
        ctx = self._ssl_ctx if url.startswith("https://") else None
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            raw = resp.read(2 * 1024 * 1024).decode("utf-8")
            hdr_sha = str(resp.headers.get("X-Script-SHA256", "")).strip()
            return raw, hdr_sha

    # ------------------------------------------------------------------
    # Registration & Startup Auto-Sync
    # ------------------------------------------------------------------
    def register(self) -> bool:
        meta = _collect_project_meta(self.project_root)
        ram_used, ram_limit, ram_pct = _read_container_memory()
        self._cached_ram_used, self._cached_ram_limit, self._cached_ram_pct = ram_used, ram_limit, ram_pct
        self._last_tele_ts = time.time()

        payload: Dict[str, Any] = {
            "agent_id": self.agent_id,
            "project_name": self.project_name,
            "hostname": socket.gethostname(),
            "cwd": str(self.project_root),
            "os": f"{platform.system()} {platform.release()}",
            "python": platform.python_version(),
            "pid": os.getpid(),
            "supervisor_mode": bool(self.supervisor and self.supervisor.exec_cmd),
            # Auto-discovered metadata (backward-compatible extra keys)
            **meta,
            "ram_used_mb": ram_used,
            "ram_limit_mb": ram_limit,
            "ram_pct": ram_pct,
        }
        if self.hub_token:
            payload["token"] = self.hub_token

        res = self._request("POST", "/api/agent/register", payload=payload, timeout=15.0)
        status = res.get("status", "")
        if status == "approved" and res.get("session_token"):
            self.session_token = str(res["session_token"])
            _log(f"Connected & approved on Hub as '{self.agent_id}' ({meta['hosting_platform']})")
            sync_files = res.get("sync_files") or []
            if sync_files:
                self._apply_sync_files(sync_files)
            return True

        _log(f"Waiting for Hub approval (status={status or 'pending'}, agent_id={self.agent_id})")
        return False

    def _apply_sync_files(self, files: List[Dict[str, Any]]) -> None:
        applied = 0
        for item in files:
            try:
                p = resolve_path(str(item["path"]), self.project_root)
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(str(item.get("content", "")), encoding="utf-8")
                applied += 1
            except Exception as exc:
                _log(f"Sync skip {item.get('path')}: {exc}")
        if applied:
            _log(f"Auto-synced {applied} file(s) from Hub.")

    # ------------------------------------------------------------------
    # Self-Update Implementation
    # ------------------------------------------------------------------
    def _do_self_update(self, task: Dict[str, Any]) -> Dict[str, Any]:
        src = task.get("content")
        expected_sha = str(task.get("sha256", "")).strip().lower()
        reexec_requested = bool(task.get("reexec", True))

        if not src:
            dl_url = str(task.get("url", "")).strip() or f"{self.hub_url}/api/agent/latest-script"
            src, hdr_sha = self._download_raw(dl_url, timeout=20.0)
            if not expected_sha and hdr_sha:
                expected_sha = hdr_sha.lower()

        if not isinstance(src, str) or len(src) < 200:
            raise ValueError("Update source is empty or unexpectedly short.")

        actual_sha = hashlib.sha256(src.encode("utf-8")).hexdigest().lower()
        if expected_sha and actual_sha != expected_sha:
            raise ValueError(f"SHA-256 mismatch (expected {expected_sha[:12]}, got {actual_sha[:12]}).")

        # Validate Python syntax strictly before touching disk
        compile(src, "hub_agent.py", "exec")

        target = Path(__file__).resolve()
        parent = target.parent
        orig_mode = target.stat().st_mode if target.exists() else 0o755

        fd, tmp_name = tempfile.mkstemp(prefix=".hub_agent_upd_", suffix=".py", dir=str(parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(src)
                fh.flush()
                os.fsync(fh.fileno())
            os.chmod(tmp_name, orig_mode)
            os.replace(tmp_name, str(target))
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise

        can_reexec = reexec_requested and not self.embedded and os.path.abspath(sys.argv[0]) == str(target)
        return {
            "updated": True,
            "path": str(target),
            "bytes": len(src.encode("utf-8")),
            "sha256": actual_sha,
            "will_reexec": can_reexec,
            "mode": "embedded" if self.embedded else ("supervisor" if (self.supervisor and self.supervisor.exec_cmd) else "standalone"),
        }

    def _schedule_reexec(self) -> None:
        """Cleanly stops managed children (no orphans) and re-execs the updated hub_agent.py."""
        time.sleep(0.8)
        _log("Self-update applied; restarting hub_agent process cleanly...")
        try:
            self.stop()
            if self.supervisor:
                self.supervisor.stop()
            _release_singleton_lock()
        except Exception as exc:
            _log(f"Cleanup before re-exec warning: {exc}")
        os.execv(sys.executable, [sys.executable] + sys.argv)

    # ------------------------------------------------------------------
    # Task Dispatcher (All 11 Legacy + 5 New Actions)
    # ------------------------------------------------------------------
    def execute_task(self, task: Dict[str, Any]) -> Dict[str, Any]:
        t0 = time.time()
        task_id = str(task.get("id", uuid.uuid4().hex[:8]))
        action = str(task.get("action", "")).strip().lower()
        result: Dict[str, Any] = {
            "agent_id": self.agent_id,
            "task_id": task_id,
            "ok": False,
            "stdout": "",
            "stderr": "",
            "returncode": 0,
            "data": None,
        }

        try:
            work_dir = (
                str(resolve_path(str(task["cwd"]), self.project_root))
                if task.get("cwd")
                else str(self.project_root)
            )

            if action == "ping":
                stats = _collect_sys_stats(self.project_root, self.supervisor)
                meta = _collect_project_meta(self.project_root)
                result["ok"] = True
                result["data"] = {
                    "agent_id": self.agent_id,
                    "project_name": self.project_name,
                    "uptime_sec": stats["uptime_sec"],
                    "cwd": str(self.project_root),
                    "bg_running": self._list_bg(),
                    "meta": meta,
                    "sys": {
                        "ram_used_mb": stats["ram_used_mb"],
                        "ram_limit_mb": stats["ram_limit_mb"],
                        "ram_pct": stats["ram_pct"],
                        "disk_used_pct": stats["disk_used_pct"],
                        "app_running": stats["app_running"],
                    },
                }

            elif action == "sys_stats":
                result["ok"] = True
                result["data"] = _collect_sys_stats(self.project_root, self.supervisor)

            elif action == "tail_logs":
                source = str(task.get("source", "managed")).strip() or "managed"
                lines = max(1, min(int(task.get("lines", 100) or 100), 500))
                available = _discover_log_files(self.project_root)
                if source == "managed":
                    if self.supervisor and self.supervisor.exec_cmd:
                        content = self.supervisor.get_recent_logs(lines)
                    else:
                        content = "(Agent is not running in --exec supervisor mode. Select a log file below.)"
                else:
                    p = resolve_path(source, self.project_root)
                    if not p.is_file():
                        raise FileNotFoundError(f"Log file not found: {source}")
                    content = _tail_file(p, lines)
                result["ok"] = True
                result["data"] = {
                    "source": source,
                    "lines": lines,
                    "content": _truncate(content, self.max_output_chars),
                    "available_logs": available,
                }

            elif action == "list_env":
                result["ok"] = True
                result["data"] = _mask_env()

            elif action == "check_local_health":
                req_port = int(task.get("port") or 0) or _detect_listening_port()
                req_path = str(task.get("path", "")).strip() or None
                probe = _probe_local_health(req_port, custom_path=req_path)
                result["ok"] = bool(probe.get("ok"))
                result["data"] = probe
                if not result["ok"] and probe.get("error"):
                    result["stderr"] = str(probe["error"])

            elif action == "self_update":
                upd = self._do_self_update(task)
                result["ok"] = True
                result["data"] = upd

            elif action == "list_files":
                sub = str(task.get("path", ".")).strip() or "."
                recursive = bool(task.get("recursive", False))
                max_entries = max(50, min(int(task.get("limit", 500) or 500), 1000))
                base = resolve_path(sub, self.project_root)
                if not base.exists():
                    raise FileNotFoundError(f"Directory not found: {sub}")
                if not base.is_dir():
                    raise NotADirectoryError(f"Not a directory: {sub}")

                entries: List[Dict[str, Any]] = []
                skip_dirs = {"node_modules", ".git", "__pycache__", ".cache", "proc", "sys", "dev"}

                def _entry_info(entry: Path) -> Optional[Dict[str, Any]]:
                    try:
                        is_sym = entry.is_symlink()
                        try:
                            is_d = entry.is_dir()
                        except OSError:
                            is_d = False
                        size = 0
                        mtime = 0
                        try:
                            st = entry.stat() if not is_sym else entry.lstat()
                            size = 0 if is_d else st.st_size
                            mtime = int(st.st_mtime)
                        except OSError:
                            pass
                        return {
                            "name": entry.name,
                            "path": _display_path(entry, self.project_root),
                            "full_path": str(entry),
                            "is_dir": is_d,
                            "is_symlink": is_sym,
                            "is_hidden": entry.name.startswith("."),
                            "size": size,
                            "mtime": mtime,
                        }
                    except OSError:
                        return None

                if recursive:
                    base_depth = len(base.parts)
                    max_depth = max(1, min(int(task.get("depth", 4) or 4), 6))
                    for cur_root, dirnames, filenames in os.walk(str(base), topdown=True, followlinks=False):
                        cur_p = Path(cur_root)
                        depth = len(cur_p.parts) - base_depth
                        if depth >= max_depth:
                            dirnames[:] = []
                        else:
                            dirnames[:] = sorted(
                                [d for d in dirnames if d not in skip_dirs],
                                key=str.lower,
                            )
                        for name in sorted(filenames, key=str.lower):
                            info = _entry_info(cur_p / name)
                            if info:
                                info["name"] = _display_path(cur_p / name, base)
                                entries.append(info)
                            if len(entries) >= max_entries:
                                break
                        if len(entries) >= max_entries:
                            break
                else:
                    children = []
                    for entry in base.iterdir():
                        info = _entry_info(entry)
                        if info:
                            children.append(info)
                    entries = sorted(children, key=lambda x: (not x["is_dir"], x["name"].lower()))

                result["ok"] = True
                result["stdout"] = f"DIR:{base}"
                result["data"] = entries

            elif action == "read_file":
                p = resolve_path(str(task["path"]), self.project_root)
                if not p.exists():
                    raise FileNotFoundError(f"File not found: {task['path']}")
                raw_size = p.stat().st_size
                content = p.read_text(encoding="utf-8", errors="replace")
                limit = 512000
                truncated = len(content) > limit
                result["ok"] = True
                result["data"] = {
                    "path": _display_path(p, self.project_root),
                    "full_path": str(p),
                    "size": raw_size,
                    "truncated": truncated,
                    "content": _truncate(content, limit),
                }

            elif action == "write_file":
                p = resolve_path(str(task["path"]), self.project_root)
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(str(task.get("content", "")), encoding="utf-8")
                result["ok"] = True
                result["data"] = {
                    "path": _display_path(p, self.project_root),
                    "bytes": p.stat().st_size,
                }

            elif action == "delete_file":
                p = resolve_path(str(task["path"]), self.project_root)
                if p.is_dir():
                    shutil.rmtree(p)
                elif p.exists() or p.is_symlink():
                    p.unlink()
                result["ok"] = True
                result["data"] = {"deleted": _display_path(p, self.project_root)}

            elif action == "run_cmd":
                cmd = str(task["cmd"])
                timeout = int(task.get("timeout", self.cmd_timeout))
                proc = _spawn_shell(
                    cmd,
                    cwd=work_dir,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                try:
                    stdout, stderr = proc.communicate(timeout=timeout)
                except subprocess.TimeoutExpired:
                    _terminate_proc(proc, timeout=3.0)
                    raise
                result["ok"] = proc.returncode == 0
                result["stdout"] = _truncate(stdout or "", self.max_output_chars)
                result["stderr"] = _truncate(stderr or "", self.max_output_chars)
                result["returncode"] = proc.returncode

            elif action == "run_script":
                timeout = int(task.get("timeout", self.cmd_timeout))
                runtime = str(task.get("runtime", "python")).lower()
                tmp_path: Optional[str] = None
                try:
                    if task.get("path"):
                        script_path = str(resolve_path(str(task["path"]), self.project_root))
                    else:
                        code = str(task.get("code", ""))
                        ext = {"python": ".py", "node": ".js", "bash": ".sh", "sh": ".sh"}.get(runtime, ".py")
                        with tempfile.NamedTemporaryFile("w", suffix=ext, delete=False, encoding="utf-8") as tmp:
                            tmp.write(code)
                            tmp_path = tmp.name
                        script_path = tmp_path

                    cmd_list = self._runtime_cmd(runtime, script_path)
                    kwargs: Dict[str, Any] = {
                        "cwd": work_dir,
                        "stdout": subprocess.PIPE,
                        "stderr": subprocess.PIPE,
                        "text": True,
                    }
                    if _IS_POSIX:
                        kwargs["start_new_session"] = True
                    proc = subprocess.Popen(cmd_list, **kwargs)
                    try:
                        stdout, stderr = proc.communicate(timeout=timeout)
                    except subprocess.TimeoutExpired:
                        _terminate_proc(proc, timeout=3.0)
                        raise
                    result["ok"] = proc.returncode == 0
                    result["stdout"] = _truncate(stdout or "", self.max_output_chars)
                    result["stderr"] = _truncate(stderr or "", self.max_output_chars)
                    result["returncode"] = proc.returncode
                finally:
                    if tmp_path:
                        try:
                            os.unlink(tmp_path)
                        except OSError:
                            pass

            elif action == "exec_bg":
                name = str(task.get("name", f"bg_{uuid.uuid4().hex[:6]}"))
                cmd = str(task["cmd"])
                with self._bg_lock:
                    old = self.bg_procs.get(name)
                    if old and old.poll() is None:
                        _terminate_proc(old, timeout=5.0)
                    log_path = os.path.join(tempfile.gettempdir(), f"hub_bg_{_sanitize_name(name)}.log")
                    with open(log_path, "ab") as log_fh:
                        proc = _spawn_shell(cmd, cwd=work_dir, stdout=log_fh, stderr=subprocess.STDOUT)
                    self.bg_procs[name] = proc
                result["ok"] = True
                result["data"] = {"name": name, "pid": proc.pid, "log_file": log_path}

            elif action == "stop_bg":
                name = str(task["name"])
                with self._bg_lock:
                    proc = self.bg_procs.pop(name, None)
                if proc and proc.poll() is None:
                    _terminate_proc(proc, timeout=5.0)
                    result["ok"] = True
                    result["data"] = {"stopped": name, "pid": proc.pid}
                else:
                    result["ok"] = False
                    result["stderr"] = f"Background task '{name}' not running."

            elif action == "list_bg":
                result["ok"] = True
                result["data"] = self._list_bg()

            elif action == "restart_main":
                if self.supervisor:
                    info = self.supervisor.restart()
                    result["ok"] = bool(info.get("ok"))
                    result["data"] = info
                    if not result["ok"]:
                        result["stderr"] = str(info.get("error", ""))
                else:
                    result["stderr"] = "Supervisor mode (--exec) not enabled."

            else:
                result["stderr"] = f"Unknown action: {action}"

        except subprocess.TimeoutExpired as exc:
            result["stderr"] = f"Timed out after {exc.timeout}s"
            result["returncode"] = -1
        except Exception as exc:
            result["stderr"] = f"{type(exc).__name__}: {exc}"
            result["returncode"] = 1

        result["elapsed_ms"] = int((time.time() - t0) * 1000)
        return result

    def _runtime_cmd(self, runtime: str, script_path: str) -> List[str]:
        if runtime in ("python", "python3", "py"):
            return [sys.executable, script_path]
        if runtime in ("node", "js", "javascript"):
            return ["node", script_path]
        if runtime == "bash":
            return [shutil.which("bash") or "sh", script_path]
        if runtime == "sh":
            return ["sh", script_path]
        return shlex.split(runtime) + [script_path]

    def _list_bg(self) -> List[Dict[str, Any]]:
        out = []
        with self._bg_lock:
            for name, proc in list(self.bg_procs.items()):
                code = proc.poll()
                out.append({"name": name, "pid": proc.pid, "running": code is None, "exit_code": code})
        return out

    def _run_and_report(self, task: Dict[str, Any]) -> None:
        res = self.execute_task(task)
        try:
            self._request("POST", "/api/agent/result", payload=res, timeout=15.0)
        except Exception as exc:
            _log(f"Failed to send result for task {res.get('task_id')}: {exc}")

        # Trigger safe re-exec ONLY after result has been reported to Hub
        if (
            str(task.get("action", "")).strip().lower() == "self_update"
            and res.get("ok")
            and isinstance(res.get("data"), dict)
            and res["data"].get("will_reexec")
        ):
            threading.Thread(target=self._schedule_reexec, daemon=True).start()

    # ------------------------------------------------------------------
    # Main Resilient Loop
    # ------------------------------------------------------------------
    def run_forever(self) -> None:
        backoff = 3.0
        while not self.stop_event.is_set():
            try:
                if not self.session_token:
                    approved = self.register()
                    if not approved:
                        self.stop_event.wait(min(backoff, 15.0))
                        backoff = min(backoff * 1.5, 15.0)
                        continue
                    backoff = 3.0

                # Refresh lightweight container RAM telemetry every 30s and piggyback on poll
                now = time.time()
                if now - self._last_tele_ts >= 30.0:
                    self._cached_ram_used, self._cached_ram_limit, self._cached_ram_pct = _read_container_memory()
                    self._last_tele_ts = now

                poll_params: Dict[str, Any] = {"agent_id": self.agent_id}
                if self._cached_ram_limit > 0:
                    poll_params["ram_used_mb"] = self._cached_ram_used
                    poll_params["ram_limit_mb"] = self._cached_ram_limit
                    poll_params["ram_pct"] = self._cached_ram_pct

                q = urllib.parse.urlencode(poll_params)
                data = self._request("GET", f"/api/agent/poll?{q}", timeout=self.poll_timeout)
                tasks = data.get("tasks") or []
                for task in tasks:
                    t = threading.Thread(target=self._run_and_report, args=(task,), daemon=True)
                    t.start()

                backoff = 3.0
                if not tasks:
                    self.stop_event.wait(self.poll_interval)

            except urllib.error.HTTPError as exc:
                if exc.code in (401, 403):
                    _log(f"Session rejected ({exc.code}); re-registering...")
                    self.session_token = None
                elif exc.code == 404:
                    _log("Hub route not ready yet (404); retrying silently...")
                else:
                    _log(f"Hub HTTP {exc.code}; retrying in {int(backoff)}s")
                self.stop_event.wait(backoff)
                backoff = min(backoff * 1.8, 30.0)

            except Exception as exc:
                _log(f"Hub unreachable ({type(exc).__name__}); retrying in {int(backoff)}s")
                self.stop_event.wait(backoff)
                backoff = min(backoff * 1.8, 30.0)

    def stop(self) -> None:
        self.stop_event.set()
        with self._bg_lock:
            for proc in self.bg_procs.values():
                _terminate_proc(proc, timeout=5.0)


def start_in_background(hub_url: Optional[str] = None) -> Optional[HubAgent]:
    """Import-and-run helper for existing Python projects (safe for multi-worker servers)."""
    try:
        project_root = _get_project_root()
        if not _acquire_singleton_lock(project_root):
            return None
        agent = HubAgent(hub_url=hub_url, embedded=True)
        t = threading.Thread(target=agent.run_forever, name="hub-agent", daemon=True)
        t.start()
        return agent
    except Exception as exc:
        _log(f"Background start skipped: {exc}")
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Universal Zero-Dependency Hub Agent")
    parser.add_argument("--hub", default=None, help="Main Hub HTTPS URL (defaults to built-in Hub URL)")
    parser.add_argument("--exec", dest="exec_cmd", default=None, help="Optional main app command to supervise")
    args = parser.parse_args()

    project_root = _get_project_root()
    supervisor = ManagedAppSupervisor(args.exec_cmd, project_root=project_root)
    agent = HubAgent(hub_url=args.hub, supervisor=supervisor, embedded=False)

    def _handle_sig(_signum: int, _frame: Any) -> None:
        agent.stop()
        supervisor.stop()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)

    if args.exec_cmd:
        t = threading.Thread(target=agent.run_forever, name="hub-agent", daemon=True)
        t.start()
        supervisor.start()
        sys.exit(supervisor.wait_forever())
    else:
        agent.run_forever()


if __name__ == "__main__":
    main()
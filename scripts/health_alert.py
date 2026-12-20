#!/usr/bin/env python3
"""Independent, read-only host probes and Matrix health alerts (stdlib only)."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import html
import ipaddress
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import time
from urllib.error import HTTPError
import urllib.parse
from urllib.request import ProxyHandler, Request, build_opener
import uuid
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows unit test environment
    fcntl = None

MIB = 1024**2
GIB = 1024**3
STATE_VERSION = 2
TARGET_KEY = "matrix"
WARNING = 1
CRITICAL = 2
COOLDOWN = {WARNING: 6 * 3600, CRITICAL: 3600}
WAKE_COOLDOWN = 600
RETRY_BACKOFF = 300
DEFAULT_HOMESERVER = "http://127.0.0.1:6167"
DEFAULT_MENTION_USER_ID = "@csbot:ave-mujica.top"
DEFAULT_MENTION_LABEL = "@csbot"
DEFAULT_EGRESS_PROXY = "http://127.0.0.1:7890"
MATRIX_VERSIONS_URL = "https://matrix.org/_matrix/client/versions"
OPENAI_MODELS_URL = "https://api.openai.com/v1/models"
MATRIX_EGRESS_TIMEOUT = 10
MATRIX_EGRESS_ATTEMPTS = 2
MATRIX_EGRESS_RETRY_DELAY = 1.0
MATRIX_EGRESS_SAMPLES = 4
SERVICES = ("csbot.service", "mihomo.service", "docker.service", "csbot-memory-guard.timer")
CONTAINERS = ("csbot-database", "csbot-napcat", "steam_monitor", "csbot-homepage", "csbot-nginx")
EGRESS_WARN_GIB = 18.0
EGRESS_CRIT_GIB = 24.0
TAILNET_NETWORK = ipaddress.ip_network("100.64.0.0/10")
PROFILE_FULL = "full"
PROFILE_EDGE = "edge"
PROFILE_GCP = "gcp"
PROFILE_SERVICES = {
    PROFILE_FULL: SERVICES,
    PROFILE_EDGE: ("tuwunel.service", "tuwunel-push-sync.service", "derper.service", "docker.service"),
    PROFILE_GCP: ("csbot.service", "csbot-dsh.service", "docker.service"),
}
PROFILE_CONTAINERS = {
    PROFILE_FULL: CONTAINERS,
    PROFILE_EDGE: ("csbot-napcat", "csbot-homepage", "teamspeak_server"),
    PROFILE_GCP: ("csbot-database", "steam_monitor", "csbot-nginx"),
}
PROFILE_PROBES = {
    PROFILE_FULL: (
        "host_resources", "systemd", "containers", "postgresql", "backend_http",
        "steam_api", "napcat_qq", "matrix_egress", "openai_egress", "logs", "outbox",
    ),
    PROFILE_EDGE: (
        "host_resources", "systemd", "containers", "napcat_qq", "matrix_egress",
        "remote_backend_http",
    ),
    PROFILE_GCP: (
        "host_resources", "systemd", "containers", "postgresql", "backend_http",
        "dsh_daemon", "steam_api", "openai_egress", "logs", "outbox", "vnstat_egress",
    ),
}

EventItem = tuple[str, str, str, bool]


@dataclass(frozen=True)
class Issue:
    level: int
    message: str
    samples: int = 2


@dataclass(frozen=True)
class MatrixConfig:
    homeserver: str
    room_id: str
    access_token: str
    mention_user_id: str = DEFAULT_MENTION_USER_ID
    mention_label: str = DEFAULT_MENTION_LABEL


def _shanghai_tz():
    try:
        return ZoneInfo("Asia/Shanghai")
    except ZoneInfoNotFoundError:
        return timezone(timedelta(hours=8))


def emit(event: str, **fields) -> None:
    # Never log HTTP responses, exception text, credentials, or message payloads.
    print(json.dumps({"event": event, **fields}, ensure_ascii=False), flush=True)


def sanitize_text(text: str) -> str:
    # Prevent dynamic probe text from accidentally matching @mentions in MatrixHub.
    return str(text).replace("@", "＠")


def command(args: list[str], timeout: int = 5) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True,
                          timeout=timeout).stdout


def request_json(opener, url: str, payload=None, headers=None, method: str | None = None, timeout: int = 5):
    data = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = Request(url, data=data, headers=headers or {}, method=method)
    with opener.open(request, timeout=timeout) as response:
        return json.loads(response.read(1024 * 1024))


def homeserver_allowed(homeserver: str) -> bool:
    """Loopback HTTP, any HTTPS, or plain HTTP strictly on the Tailnet 100.64/10."""
    if homeserver.startswith("https://"):
        return True
    if homeserver.startswith("http://127.0.0.1:"):
        return True
    if not homeserver.startswith("http://"):
        return False
    try:
        parsed = urllib.parse.urlsplit(homeserver)
        port = parsed.port
    except ValueError:
        return False
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        return False
    try:
        address = ipaddress.ip_address(parsed.hostname or "")
    except ValueError:
        return False
    return (
        address.version == 4
        and address in TAILNET_NETWORK
        and port is not None
        and 1 <= port <= 65535
        and parsed.path in ("", "/")
    )


def normalize_proxy(proxy_url: str) -> str:
    """An explicit empty/direct marker disables the proxy (GCP direct egress)."""
    raw = str(proxy_url or "").strip()
    if raw.lower() in {"", "none", "direct", "off", "false"}:
        return ""
    return raw


def proxy_opener(proxy_url: str):
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else {}
    return build_opener(ProxyHandler(proxies))


def profile_plan(profile: str = PROFILE_FULL) -> dict:
    """Resolve one profile into the exact probe/service/container matrix to run."""
    name = str(profile or PROFILE_FULL).strip().lower()
    if name not in PROFILE_PROBES:
        raise ValueError("unknown health alert profile")
    return {
        "profile": name,
        "probes": PROFILE_PROBES[name],
        "services": PROFILE_SERVICES[name],
        "containers": PROFILE_CONTAINERS[name],
    }


def parse_vnstat_monthly_tx(raw_json: str, *, now: float | None = None, iface: str = "") -> int:
    """Current-month TX bytes from `vnstat --json m` (v2 schema), or 0 if absent.

    Only outbound bytes count against the 28 GiB GCP egress allowance, so RX is
    deliberately ignored. A malformed dump or an unknown interface is an error
    rather than a silent zero.
    """
    try:
        payload = json.loads(raw_json)
    except (TypeError, ValueError):
        raise ValueError("invalid vnstat JSON") from None
    if not isinstance(payload, dict):
        raise ValueError("invalid vnstat JSON")
    interfaces = payload.get("interfaces")
    if not isinstance(interfaces, list) or not interfaces:
        raise ValueError("vnstat JSON has no interfaces")
    stamp = time.localtime(time.time() if now is None else float(now))
    wanted = (stamp.tm_year, stamp.tm_mon)
    wanted_iface = str(iface or "").strip()
    matched = False
    total = 0
    for entry in interfaces:
        if not isinstance(entry, dict):
            continue
        if wanted_iface and str(entry.get("name") or "").strip() != wanted_iface:
            continue
        matched = True
        traffic = entry.get("traffic")
        months = traffic.get("months") if isinstance(traffic, dict) else None
        if not isinstance(months, list):
            continue
        for month in months:
            if not isinstance(month, dict):
                continue
            date = month.get("date")
            if not isinstance(date, dict):
                continue
            try:
                year, number = int(date.get("year")), int(date.get("month"))
            except (TypeError, ValueError):
                continue
            if (year, number) != wanted:
                continue
            tx = month.get("tx")
            if isinstance(tx, bool) or not isinstance(tx, (int, float)):
                continue
            total += int(tx)
    if not matched:
        raise ValueError("vnstat interface not found")
    return total


def egress_issues(
    tx_bytes: int,
    *,
    warn_gib: float = EGRESS_WARN_GIB,
    crit_gib: float = EGRESS_CRIT_GIB,
) -> dict[str, Issue]:
    """Grade the current-month GCP egress against the 18/24 GiB thresholds."""
    try:
        total = max(0, int(tx_bytes))
    except (TypeError, ValueError):
        total = 0
    gib = total / GIB
    if total >= float(crit_gib) * GIB:
        return {"egress": Issue(
            CRITICAL,
            f"GCP 本月出站流量 {gib:.2f} GiB，已达严重阈值 {crit_gib:.0f} GiB（28 GiB 上限）",
            1,
        )}
    if total >= float(warn_gib) * GIB:
        return {"egress": Issue(
            WARNING,
            f"GCP 本月出站流量 {gib:.2f} GiB，超过预警阈值 {warn_gib:.0f} GiB",
        )}
    return {}


def read_secret(path) -> str:
    """Read a local token file without ever echoing its contents."""
    if not path:
        return ""
    file = Path(path)
    try:
        if not file.is_file():
            return ""
        return file.read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def dsh_daemon_ok(base_url: str, token_file: str = "", timeout: int = 5) -> bool:
    """Loopback HTTP probe of the resident DSH control plane; token stays local."""
    base = str(base_url or "").strip().rstrip("/")
    if not base:
        raise ValueError("DSH daemon URL is not configured")
    parsed = urllib.parse.urlsplit(base)
    try:
        port = parsed.port
    except ValueError:
        port = None
    if (
        parsed.scheme != "http"
        or (parsed.hostname or "") not in {"127.0.0.1", "::1", "localhost"}
        or not port
        or parsed.path not in ("", "/")
        or parsed.query
        or parsed.fragment
    ):
        # A non-loopback URL would ship the control-plane token off-host.
        raise ValueError("DSH daemon URL must be a loopback HTTP endpoint")
    headers = {"Accept": "application/json", "User-Agent": "csbot-health-alert/1.0"}
    token = read_secret(token_file)
    if token:
        headers["Authorization"] = "Bearer " + token
    opener = build_opener(ProxyHandler({}))
    result = request_json(opener, base + "/health", headers=headers, timeout=timeout)
    return isinstance(result, dict) and result.get("ok") is True


def load_config(path: Path) -> MatrixConfig:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("invalid config object")
    room_id = str(data.get("room_id") or "").strip()
    if not room_id.startswith("!"):
        raise ValueError("invalid Matrix room_id")
    access_token = str(data.get("access_token") or "").strip()
    if not access_token:
        raise ValueError("missing Matrix access_token")
    homeserver = str(data.get("homeserver") or DEFAULT_HOMESERVER).strip().rstrip("/")
    if not homeserver_allowed(homeserver):
        raise ValueError("invalid Matrix homeserver URL")
    mention_user_id = str(data.get("mention_user_id") or DEFAULT_MENTION_USER_ID).strip()
    if not mention_user_id.startswith("@") or ":" not in mention_user_id:
        raise ValueError("invalid Matrix mention_user_id")
    mention_label = str(data.get("mention_label") or DEFAULT_MENTION_LABEL).strip()
    if not mention_label.startswith("@"):
        raise ValueError("invalid Matrix mention_label")
    return MatrixConfig(
        homeserver=homeserver,
        room_id=room_id,
        access_token=access_token,
        mention_user_id=mention_user_id,
        mention_label=mention_label,
    )


def napcat_online(root: Path) -> bool:
    """Read-only check of the local NapCat QQ client via its loopback WebUI."""
    config = json.loads((root / "napcat/config/webui.json").read_text(encoding="utf-8"))
    port = int(config.get("port", 6099))
    token = config.get("token")
    if not 1 <= port <= 65535 or not token:
        raise ValueError("invalid NapCat configuration")
    base = f"http://127.0.0.1:{port}/api/"
    opener = build_opener(ProxyHandler({}))

    def post(path: str, payload: dict):
        headers = {"Content-Type": "application/json"}
        if credential:
            headers["Authorization"] = "Bearer " + credential
        result = request_json(opener, base + path, payload, headers)
        if result.get("code") != 0:
            raise RuntimeError("NapCat request failed")
        return result.get("data")

    credential = ""
    login_data = post("auth/login", {
        "hash": hashlib.sha256((str(token) + ".napcat").encode("utf-8")).hexdigest(),
    })
    credential = str(login_data["Credential"])
    status = post("QQLogin/CheckLoginStatus", {})
    return status.get("isLogin") is True and status.get("coreReady") is True


def matrix_egress_ok(
    proxy_url: str = DEFAULT_EGRESS_PROXY,
    target_url: str = MATRIX_VERSIONS_URL,
    timeout: int = MATRIX_EGRESS_TIMEOUT,
    *,
    attempts: int = MATRIX_EGRESS_ATTEMPTS,
    retry_delay: float = MATRIX_EGRESS_RETRY_DELAY,
    sleep=time.sleep,
) -> bool:
    """Read-only probe of Mihomo HTTP proxy (:7890) -> matrix.org for Tuwunel push health.

    A single time-out/format blip at night peak must not fail the sample, so the
    probe tries once more after a short pause. The waiter is injectable so tests
    never block on the real delay.
    """
    opener = proxy_opener(proxy_url)
    headers = {"Accept": "application/json", "User-Agent": "csbot-health-alert/1.0"}
    for attempt in range(max(1, attempts)):
        if attempt:
            sleep(retry_delay)
        try:
            result = request_json(opener, target_url, headers=headers, timeout=timeout)
        except Exception:
            if attempt + 1 >= attempts:
                raise
            continue
        if isinstance(result, dict) and isinstance(result.get("versions"), list) and len(result["versions"]) > 0:
            return True
        if attempt + 1 >= attempts:
            return False
    return False


def openai_egress_ok(
    proxy_url: str = DEFAULT_EGRESS_PROXY,
    target_url: str = OPENAI_MODELS_URL,
    timeout: int = 10,
) -> bool:
    """Zero-key, zero-cost probe: unauthenticated /v1/models must answer 401 JSON.

    A TLS reset, timeout, 5xx or a 2xx means the exit node is not usable for the
    CSBot OpenAI calls. Never reads a key file and never sends Authorization.
    """
    opener = proxy_opener(proxy_url)
    request = Request(
        target_url,
        headers={"Accept": "application/json", "User-Agent": "csbot-health-alert/1.0"},
        method="GET",
    )
    try:
        with opener.open(request, timeout=timeout) as response:
            response.read(64 * 1024)
        return False
    except HTTPError as exc:
        try:
            status = exc.code
            raw = exc.read(64 * 1024)
        finally:
            exc.close()
    if status != 401:
        return False
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return False
    return isinstance(payload, dict) and isinstance(payload.get("error"), dict)


class MatrixNotifier:
    """Send alerts to a configured Matrix room using Client-Server API."""

    def __init__(self, config: MatrixConfig):
        self.config = config
        self.opener = build_opener(ProxyHandler({}))

    def send(self, body: str, formatted_body: str, *, wake_supervisor: bool = False) -> str:
        if not wake_supervisor and ("@" in body or "matrix.to/#/@" in formatted_body):
            raise ValueError("unexpected mention in non-wake message")
        txn_id = uuid.uuid4().hex
        enc_room = urllib.parse.quote(self.config.room_id, safe="")
        url = f"{self.config.homeserver.rstrip('/')}/_matrix/client/v3/rooms/{enc_room}/send/m.room.message/{txn_id}"
        payload = {
            "msgtype": "m.text",
            "body": body,
            "format": "org.matrix.custom.html",
            "formatted_body": formatted_body,
            "m.mentions": {
                "user_ids": [self.config.mention_user_id] if wake_supervisor else [],
            },
        }
        headers = {
            "Content-Type": "application/json",
            "Authorization": "Bearer " + self.config.access_token,
        }
        result = request_json(self.opener, url, payload, headers, method="PUT", timeout=10)
        if not isinstance(result, dict) or not isinstance(result.get("event_id"), str) or not result["event_id"].startswith("$"):
            raise RuntimeError("Matrix alert was not acknowledged")
        return result["event_id"]


def resource_issues(disk: dict, memory: dict) -> dict[str, Issue]:
    issues = {}
    available = disk["available"]
    used = disk["used_ratio"]
    if available < 800 * MIB or used >= .97:
        issues["disk"] = Issue(CRITICAL, f"根分区可用 {available / GIB:.2f} GiB，使用率 {used:.1%}", 1)
    elif available < 2 * GIB or used >= .90:
        issues["disk"] = Issue(WARNING, f"根分区可用 {available / GIB:.2f} GiB，使用率 {used:.1%}")
    if disk["inode_ratio"] <= .01:
        issues["inodes"] = Issue(CRITICAL, f"根分区剩余 inode {disk['inode_ratio']:.1%}", 1)
    elif disk["inode_ratio"] <= .02:
        issues["inodes"] = Issue(WARNING, f"根分区剩余 inode {disk['inode_ratio']:.1%}")
    if memory["available"] <= 256 * MIB:
        issues["host_memory"] = Issue(CRITICAL, f"整机可用内存仅 {memory['available'] / MIB:.0f} MiB", 1)
    elif memory["available"] <= 512 * MIB:
        issues["host_memory"] = Issue(WARNING, f"整机可用内存仅 {memory['available'] / MIB:.0f} MiB")
    return issues


def collect(
    root: Path,
    previous: dict,
    now: float,
    *,
    profile: str = PROFILE_FULL,
    matrix_proxy: str = DEFAULT_EGRESS_PROXY,
    openai_proxy: str = DEFAULT_EGRESS_PROXY,
    dsh_daemon_url: str = "",
    dsh_token_file: str = "",
    remote_backend_url: str = "",
    vnstat_iface: str = "",
    egress_warn_gib: float = EGRESS_WARN_GIB,
    egress_crit_gib: float = EGRESS_CRIT_GIB,
) -> tuple[dict[str, Issue], dict]:
    plan = profile_plan(profile)
    issues: dict[str, Issue] = {}
    metrics: dict = {"at": now}

    def probe(key, function):
        try:
            function()
        except Exception as exc:
            issues[key] = Issue(CRITICAL, f"{key} 检查失败（{type(exc).__name__}）")

    def resources():
        disk = os.statvfs("/")
        available = disk.f_bavail * disk.f_frsize
        used = (disk.f_blocks - disk.f_bfree) * disk.f_frsize
        info = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
        metrics["disk_available"] = available
        metrics["memory_available"] = int(info["MemAvailable"].split()[0]) * 1024
        issues.update(resource_issues(
            {"available": available, "used_ratio": used / max(1, used + available),
             "inode_ratio": disk.f_favail / max(1, disk.f_files)},
            {"available": metrics["memory_available"]},
        ))

    def services():
        output = command(["systemctl", "show", *plan["services"],
                          "--property=Id,ActiveState,MemoryCurrent,NRestarts"])
        for block in output.strip().split("\n\n"):
            props = dict(line.split("=", 1) for line in block.splitlines() if "=" in line)
            name = props["Id"]
            if props.get("ActiveState") != "active":
                issues["service:" + name] = Issue(CRITICAL, f"{name} 未运行")
            if name == "csbot.service" and props.get("ActiveState") == "active":
                memory = int(props["MemoryCurrent"])
                if memory >= 1 << 63:
                    raise ValueError("memory accounting unavailable")
                if memory >= 1600 * MIB:
                    issues["backend_memory"] = Issue(CRITICAL, f"后端内存达到 {memory / MIB:.0f} MiB", 1)
                elif memory >= 1400 * MIB:
                    issues["backend_memory"] = Issue(WARNING, f"后端内存达到 {memory / MIB:.0f} MiB")
                restarts = int(props["NRestarts"])
                if restarts - previous.get("backend_restarts", restarts) >= 2:
                    issues["backend_restarts"] = Issue(CRITICAL, "后端在一次采样间隔内自动重启至少两次", 1)
                metrics["backend_restarts"] = restarts

    def containers():
        format_ = '{{json .Name}} {{.State.Running}} {{.State.Restarting}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}'
        lines = command(["docker", "inspect", "--format", format_, *plan["containers"]]).splitlines()
        if len(lines) != len(plan["containers"]):
            raise ValueError("missing container state")
        for name, line in zip(plan["containers"], lines):
            _, running, restarting, health = line.split()
            if name == "steam_monitor":
                # steam_api inspects /api/health directly with rich state & 503 grading.
                if running != "true" or restarting == "true":
                    issues["container:" + name] = Issue(CRITICAL, f"容器 {name} 未运行（running={running}, restarting={restarting}）")
            elif running != "true" or restarting == "true" or health == "unhealthy":
                issues["container:" + name] = Issue(CRITICAL, f"容器 {name} 异常（running={running}, health={health}）")

    def database():
        command(["docker", "exec", "csbot-database", "sh", "-c",
                 'exec pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB" -t 2'])

    def backend_http():
        opener = build_opener(ProxyHandler({}))
        try:
            with opener.open("http://127.0.0.1:8888/__health_alert_probe__", timeout=3) as response:
                status = response.status
        except HTTPError as exc:
            status = exc.code
            exc.close()
        if not 200 <= status < 500:
            raise RuntimeError("backend HTTP unavailable")

    def remote_backend_http():
        url = str(remote_backend_url or "").strip()
        if not url:
            raise ValueError("remote backend URL is not configured")
        opener = build_opener(ProxyHandler({}))
        try:
            with opener.open(url, timeout=5) as response:
                status = response.status
        except HTTPError as exc:
            status = exc.code
            exc.close()
        if not 200 <= status < 500:
            raise RuntimeError("remote backend HTTP unavailable")

    def steam():
        opener = build_opener(ProxyHandler({}))
        try:
            result = request_json(opener, "http://127.0.0.1:5555/api/health")
        except HTTPError as exc:
            if exc.code != 503:
                exc.close()
                raise
            raw = exc.read(1024 * 1024)
            exc.close()
            result = json.loads(raw)
        if all(result.get(key) is True for key in ("ok", "loggedOn", "friendStatusReady")) and not result.get("reconnectStopped"):
            return
        stopped = bool(result.get("reconnectStopped"))
        recovery = bool(result.get("recoveryMode"))
        attempt = int(result.get("recoveryAttempt") or 0)
        failures = int(result.get("consecutiveLoginFailures") or 0)
        err = sanitize_text(str(result.get("lastLoginError") or result.get("recoveryKind") or "unready"))[:80]
        if stopped:
            issues["steam_ready"] = Issue(CRITICAL, f"Steam Monitor 已停止自动重连（error={err}）", 1)
        elif (recovery and attempt >= 3) or (not recovery and failures >= 3):
            issues["steam_ready"] = Issue(CRITICAL, f"Steam Monitor 连续重连未恢复（attempt={attempt}, failures={failures}, error={err}）", 2)
        else:
            issues["steam_ready"] = Issue(WARNING, f"Steam Monitor 自动重连中（attempt={attempt}, error={err}）", 2)

    def napcat_qq():
        if not napcat_online(root):
            issues["qq_online"] = Issue(CRITICAL, "NapCat QQ 客户端离线")

    def matrix_egress():
        label = "Mihomo :7890" if matrix_proxy == DEFAULT_EGRESS_PROXY else (matrix_proxy or "直连")
        try:
            ok = matrix_egress_ok(matrix_proxy)
        except Exception as exc:
            issues["matrix_egress"] = Issue(
                CRITICAL,
                f"{label} -> matrix.org 出口不通（{type(exc).__name__}，影响 Tuwunel 推送）",
                MATRIX_EGRESS_SAMPLES,
            )
            return
        if not ok:
            issues["matrix_egress"] = Issue(
                CRITICAL,
                f"{label} -> matrix.org 响应格式异常（影响 Tuwunel 推送）",
                MATRIX_EGRESS_SAMPLES,
            )

    def openai_egress():
        label = "Mihomo :7890" if openai_proxy == DEFAULT_EGRESS_PROXY else (openai_proxy or "直连")
        try:
            ok = openai_egress_ok(openai_proxy)
        except Exception as exc:
            issues["openai_egress"] = Issue(
                CRITICAL,
                f"{label} -> api.openai.com 出口不通（{type(exc).__name__}，影响 CSBot OpenAI 调用）",
            )
            return
        if not ok:
            issues["openai_egress"] = Issue(
                CRITICAL,
                f"{label} -> api.openai.com 响应异常（非预期 401 JSON，影响 CSBot OpenAI 调用）",
            )

    def dsh_daemon():
        if not dsh_daemon_ok(dsh_daemon_url, dsh_token_file):
            issues["dsh_daemon"] = Issue(CRITICAL, "CSBot DSH 常驻控制面 /health 未返回 ok")

    def logs():
        current = {}
        for name in ("app.log", "err.log"):
            path = root / name
            if not path.exists():
                continue
            stat = path.stat()
            current[name] = {"inode": stat.st_ino, "size": stat.st_size}
            if stat.st_size >= 500 * MIB:
                issues["log_size:" + name] = Issue(CRITICAL, f"{name} 已达到 {stat.st_size / MIB:.0f} MiB", 1)
            elif stat.st_size >= 100 * MIB:
                issues["log_size:" + name] = Issue(WARNING, f"{name} 已达到 {stat.st_size / MIB:.0f} MiB")
        elapsed = now - previous.get("at", now)
        growth = 0
        for name, stat in current.items():
            old = previous.get("logs", {}).get(name, {})
            if stat["inode"] == old.get("inode"):
                growth += max(0, stat["size"] - old["size"])
        if elapsed >= 30 and growth * 60 / elapsed >= 5 * MIB:
            issues["log_growth"] = Issue(WARNING, f"两个运行日志合计增长 {growth * 60 / elapsed / MIB:.1f} MiB/分钟")
        metrics["logs"] = current

    def outbox():
        path = root / "data/ai/state.sqlite3"
        with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1) as db:
            db.execute("PRAGMA query_only=ON")
            count, oldest = db.execute("SELECT count(*),min(created_at) FROM outbound WHERE status='sent'").fetchone()
        if oldest is not None and now - oldest >= 1800:
            age = (now - oldest) / 3600
            issues["outgoing_index"] = Issue(CRITICAL if age >= 2 else WARNING,
                f"已发消息的归档重试积压 {count} 条，最老 {age:.1f} 小时；不会重发群消息")

    def vnstat_egress():
        output = command(["vnstat", "--json", "m"], timeout=10)
        total = parse_vnstat_monthly_tx(output, now=now, iface=vnstat_iface)
        metrics["egress_tx_bytes"] = total
        issues.update(egress_issues(total, warn_gib=egress_warn_gib, crit_gib=egress_crit_gib))

    probes = {
        "host_resources": resources,
        "systemd": services,
        "containers": containers,
        "postgresql": database,
        "backend_http": backend_http,
        "remote_backend_http": remote_backend_http,
        "steam_api": steam,
        "napcat_qq": napcat_qq,
        "matrix_egress": matrix_egress,
        "openai_egress": openai_egress,
        "dsh_daemon": dsh_daemon,
        "logs": logs,
        "outbox": outbox,
        "vnstat_egress": vnstat_egress,
    }
    for name in plan["probes"]:
        # The cross-host backend probe is optional; never alert when unconfigured.
        if name == "remote_backend_http" and not str(remote_backend_url or "").strip():
            continue
        probe(name, probes[name])
    return issues, metrics


def notifications(issues: dict[str, Issue], state: dict, now: float) -> list[EventItem]:
    if state.get("version") != STATE_VERSION:
        state.clear()
        state["version"] = STATE_VERSION
    records = state.setdefault("issues", {})
    events: list[EventItem] = []
    for key in sorted(set(records) | set(issues)):
        record = records.setdefault(key, {"bad": 0, "clear": 0, "notified": None, "recovered": False})
        if key in issues:
            issue = issues[key]
            record.update(level=issue.level, message=issue.message, clear=0, recovered=False)
            record["bad"] += 1
            if record["bad"] < issue.samples:
                continue
            record["active"] = True
            sent = record.get("notified")
            if not sent or issue.level > sent["level"] or now - sent["at"] >= COOLDOWN[issue.level]:
                is_critical = issue.level == CRITICAL
                badge = "严重" if is_critical else "预警"
                events.append((key, badge, sanitize_text(issue.message), is_critical))
        else:
            record["bad"] = 0
            record["clear"] += 1
            if record["clear"] < 2:
                continue
            if not record.get("active"):
                del records[key]
                continue
            if not record.get("recovered"):
                badge = "恢复" if record.get("notified") else "已恢复，异常期间未能送达"
                events.append((key, badge, sanitize_text(record["message"]), False))
    return events


def format_matrix_message(
    items: list[EventItem],
    host: str,
    now: float,
    *,
    wake_supervisor: bool,
    wake_throttled: bool,
    mention_user_id: str = DEFAULT_MENTION_USER_ID,
    mention_label: str = DEFAULT_MENTION_LABEL,
) -> tuple[str, str]:
    ts = datetime.fromtimestamp(now, _shanghai_tz()).isoformat(timespec="seconds")
    safe_host = sanitize_text(host)
    if any(item[3] for item in items):
        title = "CSBot 严重告警"
    elif all(item[1].startswith("恢复") or item[1].startswith("已恢复") for item in items):
        title = "CSBot 恢复通知"
    else:
        title = "CSBot 状态预警"

    plain_lines = [f"**[{title}]** `{safe_host}` · `{ts}`"]
    html_items = []
    for _, badge, detail, _ in items:
        safe_detail = sanitize_text(detail)
        plain_lines.append(f"- **[{badge}]** {safe_detail}")
        html_items.append(f"<li><strong>[{html.escape(badge)}]</strong> {html.escape(safe_detail)}</li>")

    html_parts = [
        f"<p><strong>[{html.escape(title)}]</strong> <code>{html.escape(safe_host)}</code> · <code>{html.escape(ts)}</code></p>",
        "<ul>" + "".join(html_items) + "</ul>",
    ]
    if wake_supervisor:
        plain_lines.append("")
        plain_lines.append(f"请 {mention_label} 诊断处理")
        enc_uid = urllib.parse.quote(mention_user_id, safe="@:")
        html_parts.append(
            f'<p>请 <a href="https://matrix.to/#/{enc_uid}">{html.escape(mention_label)}</a> 诊断处理</p>'
        )
    elif wake_throttled:
        plain_lines.append("")
        plain_lines.append("（距上次唤醒不足 10m，本次仅留痕防风暴）")
        html_parts.append("<p>（距上次唤醒不足 10m，本次仅留痕防风暴）</p>")

    return "\n".join(plain_lines), "".join(html_parts)


def deliver(
    events: list[EventItem],
    state: dict,
    now: float,
    sender,
    *,
    host: str | None = None,
    mention_user_id: str = DEFAULT_MENTION_USER_ID,
    mention_label: str = DEFAULT_MENTION_LABEL,
) -> None:
    if not events or now - state.get("last_attempt_at", 0) < RETRY_BACKOFF:
        return
    hostname = host or socket.gethostname()
    last_wake_at = state.get("last_wake_at")
    can_wake = last_wake_at is None or (now - float(last_wake_at)) >= WAKE_COOLDOWN

    included: list[EventItem] = []
    body = ""
    html_body = ""
    wake_supervisor = False

    for item in events:
        candidate = [*included, item]
        cand_critical = any(x[3] for x in candidate)
        cand_wake = bool(cand_critical and can_wake)
        cand_throttled = bool(cand_critical and not can_wake)
        cand_body, cand_html = format_matrix_message(
            candidate,
            hostname,
            now,
            wake_supervisor=cand_wake,
            wake_throttled=cand_throttled,
            mention_user_id=mention_user_id,
            mention_label=mention_label,
        )
        if len(cand_body) > 3000 and included:
            break
        included = candidate
        body = cand_body
        html_body = cand_html
        wake_supervisor = cand_wake

    if not included:
        return

    try:
        sender(body, html_body, wake_supervisor=wake_supervisor)
    except Exception as exc:
        state["last_attempt_at"] = now
        emit("notification_failed", error_type=type(exc).__name__)
        return

    state.pop("last_attempt_at", None)
    if wake_supervisor:
        state["last_wake_at"] = now
    for key, _, _, _ in included:
        record = state["issues"][key]
        if record["clear"] >= 2:
            record["recovered"] = True
            del state["issues"][key]
        else:
            record["notified"] = {"at": now, "level": record["level"]}
    emit("notification_delivered", issue_count=len(included), wake_supervisor=wake_supervisor)


def save_state(path: Path, state: dict) -> None:
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as file:
        os.chmod(temporary, 0o600)
        json.dump(state, file, ensure_ascii=False)
        file.flush()
        os.fsync(file.fileno())
    temporary.replace(path)


def run(root: Path, config: MatrixConfig | None, state: dict, dry_run: bool, *,
        probe_options: dict | None = None) -> None:
    now = time.time()
    issues, metrics = collect(root, state.get("metrics", {}), now, **(probe_options or {}))
    emit("sample", at=datetime.fromtimestamp(now, _shanghai_tz()).isoformat(),
         issues={key: {"level": issue.level, "message": issue.message} for key, issue in issues.items()},
         disk_available_mib=round(metrics.get("disk_available", 0) / MIB),
         memory_available_mib=round(metrics.get("memory_available", 0) / MIB), dry_run=dry_run)
    if dry_run:
        return
    if config is None:
        raise ValueError("Matrix config is required when not in dry-run mode")
    events = notifications(issues, state, now)
    state["metrics"] = metrics
    notifier = MatrixNotifier(config)
    deliver(
        events,
        state,
        now,
        notifier.send,
        mention_user_id=config.mention_user_id,
        mention_label=config.mention_label,
    )


def send_test_notification(config: MatrixConfig, host: str | None = None, now: float | None = None) -> str:
    ts_now = time.time() if now is None else now
    safe_host = sanitize_text(host or socket.gethostname())
    ts = datetime.fromtimestamp(ts_now, _shanghai_tz()).isoformat(timespec="seconds")
    body = f"**[CSBot 告警通道自检]** `{safe_host}` · `{ts}`\n- Matrix 告警通道连通正常（旧 QQ 私聊告警链路已移除）"
    html_body = (
        f"<p><strong>[CSBot 告警通道自检]</strong> <code>{html.escape(safe_host)}</code> · <code>{html.escape(ts)}</code></p>"
        "<ul><li>Matrix 告警通道连通正常（旧 QQ 私聊告警链路已移除）</li></ul>"
    )
    return MatrixNotifier(config).send(body, html_body, wake_supervisor=False)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("/home/ubuntu/csbot"))
    parser.add_argument("--config", type=Path, default=Path("/etc/csbot-health-alert.json"))
    parser.add_argument("--state-dir", type=Path, default=Path("/run/csbot-health-alert"))
    parser.add_argument("--dry-run", action="store_true", help="read-only probes; no notifications or state writes")
    parser.add_argument("--send-test", action="store_true", help="send one non-mention Matrix test message")
    parser.add_argument("--profile", choices=(PROFILE_FULL, PROFILE_EDGE, PROFILE_GCP), default=PROFILE_FULL,
                        help="probe matrix: full host, edge cgserver, or gcp backend")
    parser.add_argument("--matrix-proxy", default=DEFAULT_EGRESS_PROXY,
                        help="HTTP proxy for the Matrix egress probe; empty/direct disables it")
    parser.add_argument("--openai-proxy", default=None,
                        help="HTTP proxy for the OpenAI egress probe; empty/direct probes directly "
                             f"(default {DEFAULT_EGRESS_PROXY}, direct for --profile {PROFILE_GCP})")
    parser.add_argument("--dsh-daemon-url", default="", help="resident DSH control plane URL (gcp)")
    parser.add_argument("--dsh-token-file", default="", help="read-only control plane token file (gcp)")
    parser.add_argument("--remote-backend-url", default="", help="Tailnet GCP backend probe URL (edge)")
    parser.add_argument("--vnstat-iface", default="", help="vnstat interface to grade (gcp, e.g. ens4)")
    parser.add_argument("--egress-warn-gib", type=float, default=EGRESS_WARN_GIB)
    parser.add_argument("--egress-crit-gib", type=float, default=EGRESS_CRIT_GIB)
    args = parser.parse_args()
    # GCP has direct international egress; cgserver still needs the local Mihomo hop.
    default_openai_proxy = "" if args.profile == PROFILE_GCP else DEFAULT_EGRESS_PROXY
    probe_options = {
        "profile": args.profile,
        "matrix_proxy": normalize_proxy(args.matrix_proxy),
        "openai_proxy": normalize_proxy(
            default_openai_proxy if args.openai_proxy is None else args.openai_proxy),
        "dsh_daemon_url": args.dsh_daemon_url or (
            "http://127.0.0.1:32151" if args.profile == PROFILE_GCP else ""),
        "dsh_token_file": args.dsh_token_file,
        "remote_backend_url": args.remote_backend_url,
        "vnstat_iface": args.vnstat_iface,
        "egress_warn_gib": args.egress_warn_gib,
        "egress_crit_gib": args.egress_crit_gib,
    }
    try:
        if args.send_test:
            config = load_config(args.config)
            event_id = send_test_notification(config)
            emit("test_notification_delivered", event_id=event_id)
            return 0
        if args.dry_run:
            config = load_config(args.config) if args.config.exists() else None
            run(args.root.resolve(), config, {}, True, probe_options=probe_options)
            return 0
        config = load_config(args.config)
        args.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        with (args.state_dir / "lock").open("a", encoding="utf-8") as lock:
            if fcntl is not None:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    emit("skipped", reason="another_monitor_is_running")
                    return 0
            path = args.state_dir / "state.json"
            try:
                state = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"version": STATE_VERSION}
            except (ValueError, OSError):
                state = {"version": STATE_VERSION}
                emit("state_reset", reason="previous_state_unreadable")
            run(args.root.resolve(), config, state, False, probe_options=probe_options)
            save_state(path, state)
    except Exception as exc:
        emit("monitor_failed", error_type=type(exc).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

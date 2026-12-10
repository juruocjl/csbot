#!/usr/bin/env python3
"""Local health and memory probe for the Windows CSBot stack.

Checks (all loopback only):
  * PostgreSQL 15          TCP 127.0.0.1:5432 must accept a connection.
  * Steam Monitor          GET http://127.0.0.1:5555/api/health (2xx = ok).
  * CSBot backend          GET http://127.0.0.1:8888/__health_alert_probe__;
                           any HTTP response (200, 404, ...) means the process is up,
                           only connection errors / timeouts count as down.
  * Sandbox proxy          only when CS_AI_SANDBOX_PROXY_URL is set: TCP connect to
                           its host:port.

It also reports the WorkingSet / Private memory (MB) of the backend and the Steam
Monitor (identified through their PID files) and of all postgres.exe processes.

Privacy rules enforced here:
  * .env files are never opened, and no credential, DSN, password or token is read.
  * HTTP requests are plain GETs without any authentication header.
  * Failure details contain only host:port and the exception type name, never a URL
    with user info.

Output: one JSON object on stdout. Exit code 0 when everything is ok, 1 otherwise
(a stopped service is a normal condition for the JSON, not a crash). Python 3.12,
standard library only; psutil is used when importable, otherwise tasklist /FO CSV.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import re
import socket
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any

try:  # optional acceleration; the script works without it
    import psutil  # type: ignore
except Exception:  # pragma: no cover - psutil is optional
    psutil = None

LOOPBACK = "127.0.0.1"
CREATE_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


# --------------------------------------------------------------------------- #
# small helpers
# --------------------------------------------------------------------------- #
def _mb(value: Any) -> float | None:
    """Bytes -> MB with one decimal, or None when unavailable."""
    if value is None:
        return None
    try:
        return round(float(value) / (1024 * 1024), 1)
    except (TypeError, ValueError):
        return None


def _tcp_probe(host: str, port: int, timeout: float) -> tuple[bool, str]:
    endpoint = f"{host}:{port}"
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, f"tcp {endpoint} reachable"
    except OSError as exc:  # includes socket.timeout / ConnectionRefusedError
        return False, f"tcp {endpoint} failed: {type(exc).__name__}"


def _opener() -> urllib.request.OpenerDirector:
    # Empty ProxyHandler: loopback must never go through a system proxy.
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _http_probe(url: str, timeout: float, accept_any_status: bool = False) -> tuple[bool, str]:
    """GET a loopback URL; never send credentials, never echo the URL."""
    try:
        request = urllib.request.Request(
            url,
            method="GET",
            headers={"User-Agent": "csbot-local-health/1"},
        )
        with _opener().open(request, timeout=timeout) as response:
            status = int(response.status)
            try:
                response.read(4096)
            except Exception:
                pass
    except urllib.error.HTTPError as exc:
        status = int(exc.code)
        try:
            exc.read(4096)
        except Exception:
            pass
        try:
            exc.close()
        except Exception:
            pass
    except urllib.error.URLError as exc:
        reason = getattr(exc, "reason", exc)
        return False, f"http connect failed: {type(reason).__name__}"
    except OSError as exc:
        return False, f"http connect failed: {type(exc).__name__}"

    if accept_any_status or 200 <= status < 300:
        return True, f"http {status}"
    if status == 503:
        return False, "http 503 (service up, not ready)"
    return False, f"http {status}"


def _proxy_endpoint(url: str) -> tuple[str, int] | None:
    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port
    except ValueError:
        return None
    if parsed.scheme.lower() not in {"http", "https", "tcp"}:
        return None
    host = parsed.hostname
    if not host:
        return None
    if port is None:
        port = 443 if parsed.scheme.lower() == "https" else 80
    return host, int(port)


# --------------------------------------------------------------------------- #
# process memory
# --------------------------------------------------------------------------- #
def _parse_tasklist_memory(raw: str) -> int | None:
    digits = re.sub(r"[^0-9]", "", raw or "")
    if not digits:
        return None
    try:
        return int(digits) * 1024  # tasklist prints "12,345 K"
    except ValueError:
        return None


def _tasklist_rows(image_name: str | None = None, pid: int | None = None) -> list[tuple[str, int, int | None]]:
    command = ["tasklist", "/FO", "CSV", "/NH"]
    if image_name:
        command += ["/FI", f"IMAGENAME eq {image_name}"]
    elif pid is not None:
        command += ["/FI", f"PID eq {pid}"]
    try:
        completed = subprocess.run(
            command,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=15,
            creationflags=CREATE_NO_WINDOW,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    if completed.returncode != 0:
        return []

    rows: list[tuple[str, int, int | None]] = []
    for row in csv.reader(io.StringIO(completed.stdout or "")):
        if len(row) < 5:
            continue
        image = row[0].strip()
        if not image.lower().endswith(".exe"):
            continue  # "INFO: No tasks are running..." line
        try:
            row_pid = int(row[1])
        except ValueError:
            continue
        rows.append((image, row_pid, _parse_tasklist_memory(row[4])))
    return rows


def _memory_for_pid(pid: int | None) -> dict[str, Any] | None:
    if not pid:
        return None
    if psutil is not None:
        try:
            info = psutil.Process(int(pid)).memory_info()
            return {
                "pid": int(pid),
                "working_set": _mb(getattr(info, "rss", None)),
                "private": _mb(getattr(info, "private", None)),
            }
        except Exception:
            pass
    for _, row_pid, memory_bytes in _tasklist_rows(pid=int(pid)):
        if row_pid == int(pid):
            return {"pid": int(pid), "working_set": _mb(memory_bytes), "private": None}
    return None


def _postgres_memory() -> dict[str, Any] | None:
    if psutil is not None:
        working_set = 0
        private = 0
        private_known = True
        count = 0
        try:
            processes = psutil.process_iter(["name"])
        except Exception:
            processes = []
        for process in processes:
            try:
                if str(process.info.get("name") or "").lower() != "postgres.exe":
                    continue
                info = process.memory_info()
                working_set += int(getattr(info, "rss", 0) or 0)
                private_value = getattr(info, "private", None)
                if private_value is None:
                    private_known = False
                else:
                    private += int(private_value)
                count += 1
            except Exception:
                continue
        if count == 0:
            return None
        return {
            "processes": count,
            "working_set": _mb(working_set),
            "private": _mb(private) if private_known else None,
        }

    rows = [row for row in _tasklist_rows(image_name="postgres.exe") if row[0].lower() == "postgres.exe"]
    if not rows:
        return None
    values = [value for _, _, value in rows if value is not None]
    return {
        "processes": len(rows),
        "working_set": _mb(sum(values)) if values else None,
        "private": None,
    }


# --------------------------------------------------------------------------- #
# PID files
# --------------------------------------------------------------------------- #
def _read_pid(path: Path | None) -> int | None:
    if path is None:
        return None
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return None
    if not lines:
        return None
    try:
        value = int(lines[0].strip())
    except ValueError:
        return None
    return value if value > 0 else None


def _steam_pid_file(work_dir: Path) -> Path | None:
    candidates = [
        work_dir / ".csbot-steam-monitor.pid",
        work_dir.parent / "steam_monitor_js" / ".csbot-steam-monitor.pid",
    ]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return None


# --------------------------------------------------------------------------- #
# report
# --------------------------------------------------------------------------- #
def build_report(args: argparse.Namespace) -> dict[str, Any]:
    work_dir = Path(args.work_dir).expanduser()
    issues: list[str] = []

    pg_ok, pg_detail = _tcp_probe(LOOPBACK, int(args.pg_port), args.timeout)
    if not pg_ok:
        issues.append(f"pg15: {pg_detail}")

    steam_ok, steam_detail = _http_probe(
        f"http://{LOOPBACK}:{int(args.steam_port)}/api/health",
        args.timeout,
    )
    if not steam_ok:
        issues.append(f"steam_monitor: {steam_detail}")

    csbot_ok, csbot_detail = _http_probe(
        f"http://{LOOPBACK}:{int(args.csbot_port)}/__health_alert_probe__",
        args.timeout,
        accept_any_status=True,
    )
    if not csbot_ok:
        issues.append(f"csbot: {csbot_detail}")

    sandbox_url = (os.environ.get("CS_AI_SANDBOX_PROXY_URL") or "").strip()
    sandbox_proxy: dict[str, Any] | None = None
    if sandbox_url:
        endpoint = _proxy_endpoint(sandbox_url)
        if endpoint is None:
            sandbox_proxy = {"ok": False, "detail": "sandbox proxy URL has no usable host:port"}
        else:
            sandbox_host, sandbox_port = endpoint
            sandbox_ok, sandbox_detail = _tcp_probe(sandbox_host, sandbox_port, args.timeout)
            sandbox_proxy = {"ok": sandbox_ok, "detail": sandbox_detail}
        if not sandbox_proxy["ok"]:
            issues.append(f"sandbox_proxy: {sandbox_proxy['detail']}")

    backend_pid = _read_pid(work_dir / ".csbot-backend.pid")
    steam_pid = _read_pid(_steam_pid_file(work_dir))

    memory = {
        "pg15": _postgres_memory(),
        "csbot": _memory_for_pid(backend_pid),
        "steam_monitor": _memory_for_pid(steam_pid),
    }

    return {
        "checked_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "work_dir": str(work_dir),
        "pg15": {"ok": pg_ok, "detail": pg_detail},
        "steam_monitor": {"ok": steam_ok, "detail": steam_detail},
        "csbot": {"ok": csbot_ok, "detail": csbot_detail},
        "sandbox_proxy": sandbox_proxy,
        "memory_mb": memory,
        "issues": issues,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    default_work_dir = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(
        description="Probe the local CSBot stack and print one JSON object.",
    )
    parser.add_argument(
        "--work-dir",
        default=str(default_work_dir),
        help="CSBot repository root (default: two levels above this script).",
    )
    parser.add_argument("--pg-port", type=int, default=5432, help="PostgreSQL TCP port (default 5432).")
    parser.add_argument("--csbot-port", type=int, default=8888, help="Backend HTTP port (default 8888).")
    parser.add_argument("--steam-port", type=int, default=5555, help="Steam Monitor HTTP port (default 5555).")
    parser.add_argument("--timeout", type=float, default=3.0, help="Per-probe timeout in seconds (default 3).")
    parser.add_argument("--indent", type=int, default=None, help="JSON indentation width (compact by default).")
    parser.add_argument(
        "--json",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Emit one JSON object on stdout (default: on; use --no-json for plain text).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        report = build_report(args)
    except Exception as exc:  # keep the contract: always a single JSON object
        report = {
            "checked_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "issues": [f"probe error: {type(exc).__name__}"],
        }
        print(json.dumps(report, ensure_ascii=True, indent=args.indent))
        return 1

    all_ok = (
        report["pg15"]["ok"]
        and report["steam_monitor"]["ok"]
        and report["csbot"]["ok"]
        and (report["sandbox_proxy"] is None or bool(report["sandbox_proxy"]["ok"]))
    )

    if args.json:
        print(json.dumps(report, ensure_ascii=True, indent=args.indent))
    else:
        for name in ("pg15", "steam_monitor", "csbot"):
            state = "ok" if report[name]["ok"] else "down"
            print(f"{name}: {state} ({report[name]['detail']})")
        sandbox = report["sandbox_proxy"]
        if sandbox is None:
            print("sandbox_proxy: not configured")
        else:
            state = "ok" if sandbox["ok"] else "down"
            print(f"sandbox_proxy: {state} ({sandbox['detail']})")
        for issue in report["issues"]:
            print(f"issue: {issue}")

    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())

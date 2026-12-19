"""DSH process supervisor. One durable scope, one live process at a time."""
import asyncio
from contextlib import nullcontext, suppress
import hashlib
import hmac
import inspect
import json
import logging
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import subprocess
import threading
from urllib.parse import urlsplit
from uuid import uuid4

from .persona import TURN_STYLE_HINTS, build_system_prompt, resolve_base_persona
from .source import source_snapshot
from .usage import normalize_dsh_usage
from .browser_fetch import fetch_page_with_browser
from .html_render import (
    DEFAULT_DEVICE_SCALE_FACTOR,
    DEFAULT_WAIT_MS,
    DEFAULT_WIDTH,
    MAX_HTML_FILE_BYTES,
    MAX_HTML_RENDERS_PER_TURN,
    render_html_to_image,
    validate_html_render_request,
)
from .issue_report import (
    MAX_ISSUE_REPORTS_PER_TURN,
    report_issue,
    validate_issue_report_request,
)
from .image_send import MAX_SEND_IMAGES_PER_TURN, prepare_send_images
from .csqaq import csqaq_api_call
from .openai_support import (
    DEFAULT_IMAGE_MODEL,
    OpenAICircuitBreaker,
    generate_openai_image,
    is_openai_endpoint,
    is_openai_non_reasoning_model,
    normalize_openai_base_url,
    openai_circuit_breaker,
    resolve_deepseek_aux,
    resolve_openai_connect_timeout_ms,
    resolve_openai_fallback,
    resolve_openai_proxy,
)

RUNTIME = Path(__file__).resolve().parent
LIVE_SLOTS = asyncio.Semaphore(1)
ACTIVE = {}
logger = logging.getLogger(__name__)

# Windows needs these to start node/Chromium correctly; nothing else from the
# bot's environment is inherited (no DB, SSH, proxy or provider secrets).
_WINDOWS_CHILD_ENV = ('SYSTEMROOT', 'WINDIR', 'COMSPEC', 'TEMP', 'TMP',
                      'APPDATA', 'LOCALAPPDATA', 'PATHEXT')


def _resolve_dsh_command():
    """Return the argv prefix that starts the DSH CLI.

    Windows cannot execute the npm ``.bin/dsh`` shim (it is a shell script and
    raises ``OSError: [WinError 193]``); running ``bin.js`` through node also
    avoids the ``.cmd`` console flash.  The npm shim stays the fallback.
    """
    bin_js = RUNTIME / 'dsh/node_modules/@deepseek-ai/dsh/lib/bin.js'
    node_exe = shutil.which('node')
    if node_exe and bin_js.is_file():
        return [node_exe, str(bin_js)]
    executable = RUNTIME / 'dsh/node_modules/.bin/dsh'
    if executable.is_file():
        return [str(executable)]
    raise ValueError('DSH runtime not installed; run deployment preflight')


def _child_env(root):
    """Minimal child environment; sensitive host variables are never inherited."""
    env = {'PATH': os.environ.get('PATH', '/usr/local/bin:/usr/bin:/bin'), 'HOME': str(root)}
    if os.name == 'nt':
        for name in _WINDOWS_CHILD_ENV:
            value = os.environ.get(name)
            if value:
                env[name] = value
        # Node and pyppeteer resolve the user profile instead of HOME on Windows.
        env['USERPROFILE'] = str(root)
    return env


_SECRET_PATTERN = re.compile(
    r"(?i)(sk-[a-z0-9_-]{8,}|bearer\s+[a-z0-9._~+/=-]{8,}"
    r"|(?:api[_-]?key|access[_-]?token|token|secret|password)\s*[=:]\s*\S+"
    r"|https?://[^/\s:@]+:[^/\s@]+@)")


def sanitize_error_summary(exc, limit=300):
    """One-line, credential-free failure summary for logs and the run record."""
    text = " ".join(f"{type(exc).__name__}: {exc}".split())
    return _SECRET_PATTERN.sub("[REDACTED]", text)[:limit]


def _is_link(path):
    """True for a symlink or Windows junction (DRIVE-relative or mount point)."""
    try:
        info = os.lstat(path)
    except OSError:
        return False
    return bool(getattr(info, "st_reparse_tag", 0) or (getattr(info, "st_file_attributes", 0) & 0x400))


def _is_plain_entry(path):
    """True when a shared fallback entry is a plain copy DSH cannot heal over."""
    if not os.path.lexists(path):
        return False  # absent entries are created by the healer
    if _is_link(path):
        return False  # symlink/junction: exactly what dsh-app-boot maintains
    if not os.path.isdir(path):
        return True  # a stray file blocks the healer too
    try:
        record = json.loads((path / "package.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return True
    return not ((record.get("dsh") or {}).get("moduleFallback") or {}).get("targets")


def _fallback_entries(modules):
    for entry in modules.iterdir():
        # `@scope` is a real directory holding one junction/symlink per package;
        # anything else (including a junction) is a package entry itself.
        if entry.name.startswith("@") and entry.is_dir() and not _is_link(entry):
            yield from entry.iterdir()
        else:
            yield entry


def repair_profile_cache(home):
    """Move a Linux→Windows-degraded DSH profile cache aside so DSH can rebuild it.

    Copying the service tree from Linux turned the pnpm symlinks under
    ``<DSH_HOME>/profiles/node_modules`` into ordinary directories.  The
    ``dsh-app-boot`` module-fallback healer only accepts a symlink/junction or
    its own packaged proxy record there, and otherwise aborts the whole launch
    with ``exists and is not a symlink or dsh-managed module proxy`` — the
    process then exits before ``ready`` and every turn ends as a bare
    ``RuntimeError`` after ~2s.  That tree is a disposable cache (junction
    targets plus generated package.json/cordis.yml), so quarantine it once and
    let DSH recreate it.  Returns a short note when it acted.
    """
    modules = Path(home) / "profiles" / "node_modules"
    if not modules.is_dir():
        return ""
    try:
        entries = list(_fallback_entries(modules))
    except OSError:
        return ""
    if not entries:
        return ""
    damaged = [entry for entry in entries if _is_plain_entry(entry)]
    if not damaged:
        return ""
    # Only act on the migration signature: the anchor package the healer always
    # validates is broken, or the whole tree was dereferenced.  A stray leftover
    # directory next to healthy junctions must not trigger a rebuild per turn.
    if not _is_plain_entry(modules / "@deepseek-ai" / "dsh") and len(damaged) != len(entries):
        return ""
    profiles = modules.parent
    target = profiles.parent / "profiles.incompatible"
    try:
        if target.exists():
            shutil.rmtree(target, ignore_errors=True)
        if target.exists():
            target = profiles.parent / f"profiles.incompatible-{uuid4().hex[:6]}"
        profiles.rename(target)
    except OSError:
        return ""
    return (f"{len(damaged)}/{len(entries)} package entries were plain directories "
            f"(not junctions); cache moved to {target.name}")


async def steer_run(run_id,text):
    """Return False only when nothing was delivered; uncertain delivery never retries."""
    control=ACTIVE.get(run_id)
    if control is None:return False
    return await control(text)

SYSTEM_PROMPT = build_system_prompt("fish")


def image_suffix(path: Path) -> str | None:
    """Recognize the stored bytes, including legacy rows without MIME metadata."""
    with path.open("rb") as source:
        header=source.read(16)
    if header.startswith(b"\xff\xd8\xff"): return ".jpg"
    if header.startswith(b"\x89PNG\r\n\x1a\n"): return ".png"
    if header[:4]==b"RIFF" and header[8:12]==b"WEBP": return ".webp"
    if header[:6] in (b"GIF87a",b"GIF89a"): return ".gif"
    return None


def readable_image_view(result: dict, artifacts: Path, views: list[Path]) -> dict:
    """Give DSH a matching extension without altering archived original bytes."""
    source = result.get("full_path")
    if not source: return result
    source = Path(source)
    if source.is_symlink() or not source.is_file():
        return result
    suffix=image_suffix(source)
    if not suffix or source.suffix.lower()==suffix: return result
    artifacts.mkdir(parents=True, exist_ok=True)
    view = artifacts / f"image-view-{uuid4().hex}{suffix}"
    try:
        os.link(source, view)
    except OSError:
        shutil.copyfile(source, view)
    views.append(view)
    return result | {"full_path": str(view)}


def authorize_download_group_file(result, artifacts: Path, paths: set, image_views: list,
                                  register_image_path) -> dict:
    """群文件/转发图片结果进入本轮只读授权，必要时给出后缀匹配视图。

    普通文件只需 ``read``；图片还要让 ``read_image`` 拿到真实后缀，
    否则 DSH 会因扩展名与魔数不符而拒绝读取。
    """
    if not isinstance(result, dict):
        return result
    if result.get("full_path") or result.get("thumbnail_path"):
        # 转发内图片走私有 MediaCache，路径后缀固定 .png，需按真实字节再校验一次。
        result = readable_image_view(result, artifacts, image_views)
        for field in ("full_path", "thumbnail_path"):
            if result.get(field):
                paths.add(str(result[field]))
                register_image_path(result[field])
    host = result.get("host_path")
    if host:
        original = str(host)
        paths.add(original)
        register_image_path(original)
        if result.get("is_image"):
            view = readable_image_view({"full_path": original}, artifacts, image_views)
            matched = view.get("full_path")
            if matched and str(matched) != original:
                paths.add(str(matched))
                register_image_path(matched)
                # 模型只应拿到能直接 read_image 的路径，原始无匹配后缀路径另行保留。
                result["host_path_original"] = original
                result["host_path"] = str(matched)
    return result


def authorize_forward_media(result, paths: set, register_image_path) -> None:
    """把 read_forward(fetch_images=True) 递归带回的图片路径加入本轮授权。"""
    def walk(value):
        if isinstance(value, dict):
            for field in ("full_path", "thumbnail_path"):
                if value.get(field):
                    paths.add(str(value[field]))
                    register_image_path(value[field])
            for item in value.values():
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(result)


def scope_key(channel: str, group_id: str, user_id: str, conversation="default"):
    if channel == "qq":
        identity = f"qq:{group_id}"
    elif channel == "web":
        identity = f"web:{group_id}:{user_id}:{conversation}"
    elif channel == "report":
        identity = f"report:{group_id}:{conversation}"
    elif channel == "birthday":
        identity = f"birthday:{group_id}:{conversation}"
    else:
        raise ValueError("unknown conversation channel")
    return hashlib.sha256(identity.encode()).hexdigest()


def _snapshot_memory_dir(source_dir: Path, target_dir: Path) -> bool:
    """Hot-copy a group's Mneme SQLite database for read-only mounting.

    The SQLite online backup API copies a consistent snapshot including data
    still sitting in the source ``-wal`` file, without taking any write lock on
    the live database. Only a regular ``memory.db`` is accepted, so a symlink
    cannot redirect the snapshot to an unrelated file.
    """
    source = Path(source_dir)
    info = source / "memory.db"
    target = Path(target_dir)
    if not source.is_dir() or info.is_symlink() or not info.is_file():
        return False
    if source.resolve() == target.resolve():
        return False  # never snapshot a directory onto itself
    target.mkdir(parents=True, exist_ok=True)
    os.chmod(target, 0o700)
    destination = target / "memory.db"
    for suffix in ("", "-wal", "-shm"):
        stale = destination.with_name(destination.name + suffix)
        if stale.exists() or stale.is_symlink():
            stale.unlink(missing_ok=True)
    src_conn = sqlite3.connect(f"file:{info}?mode=ro", uri=True)
    try:
        dst_conn = sqlite3.connect(destination)
        try:
            src_conn.backup(dst_conn)
            dst_conn.commit()
        finally:
            dst_conn.close()
    finally:
        src_conn.close()
    os.chmod(destination, 0o600)
    return True


def render_profile(env):
    values={"$"+key:value for key,value in env.items()}
    provider=env.get("CSBOT_PROVIDER","deepseek-official")
    values["$CSBOT_PROVIDER"]=provider
    values["$REMEMBER"]=env["CSBOT_REMEMBER"]=="1"
    values["@modusensus/dsh-mneme"]=str(RUNTIME/"dsh/mneme.mjs")
    values["$MODELS"]=[{"id":env["CSBOT_MODEL"],"contextWindow":int(env["DSH_CONTEXT_WINDOW"]),
                        "maxTokens":8192,"inputModalities":["text","image"] if env["CSBOT_VISION"]=="1" else ["text"]}]
    def replace(value):
        if isinstance(value,str): return values.get(value,value)
        if isinstance(value,list): return [replace(item) for item in value]
        if isinstance(value,dict): return {key:replace(item) for key,item in value.items()}
        return value
    profile=replace(json.loads((RUNTIME/"dsh/profile.json").read_text()))
    # Dual-provider side channel: main chat/compaction/images stay on OpenAI,
    # while memory distill + verification run on domestic direct deepseek-flash.
    aux_enabled=bool(provider=="openai" and env.get("CSBOT_AUX_PROVIDER")=="deepseek-official"
                     and env.get("CSBOT_AUX_MODEL") and env.get("DEEPSEEK_API_KEY"))
    # Primary-channel fallback stays orthogonal to the aux switch: the same
    # domestic provider is mounted even when CS_AI_AUX_ENABLE=0.
    fallback_enabled=bool(provider=="openai" and env.get("CSBOT_FALLBACK_PROVIDER")=="deepseek-official"
                          and env.get("CSBOT_FALLBACK_MODEL") and env.get("DEEPSEEK_API_KEY"))
    if provider=="openai":
        for index,item in enumerate(profile):
            if item.get("id")=="llm-deepseek":
                if aux_enabled or fallback_enabled:
                    deepseek_config=dict(item.get("config") or {})
                    models=[]
                    for ident,context_key,context_default in (
                        (env.get("CSBOT_AUX_MODEL"),"CSBOT_AUX_CONTEXT_WINDOW","65536"),
                        (env.get("CSBOT_FALLBACK_MODEL"),"CSBOT_FALLBACK_CONTEXT_WINDOW",None),
                    ):
                        if not ident or any(entry["id"]==ident for entry in models): continue
                        context_window=(int(env[context_key]) if env.get(context_key) else None)
                        if context_window is None:
                            context_window=(int(context_default) if context_default else 65536)
                        models.append({"id":ident,"contextWindow":context_window,
                                       "maxTokens":8192,"inputModalities":["text"]})
                    deepseek_config["models"]=models
                    profile[index]={"id":"llm-deepseek","config":deepseek_config}
                else:
                    profile[index]={"id":"llm-deepseek","disabled":True}
                break
        if aux_enabled:
            for entry in profile:
                if not isinstance(entry,dict): continue
                for item in entry.get("insert") or []:
                    if isinstance(item,dict) and item.get("id")=="mneme":
                        mneme_config=dict(item.get("config") or {})
                        mneme_config["summarizeProvider"]=env["CSBOT_AUX_PROVIDER"]
                        mneme_config["summarizeModel"]=env["CSBOT_AUX_MODEL"]
                        mneme_config["summarizeReasoningEffort"]="off"
                        item["config"]=mneme_config
                        break
        model=env["CSBOT_MODEL"]
        non_reasoning=is_openai_non_reasoning_model(model)
        model_profile={
            "id":model,"name":model,"contextWindow":int(env["DSH_CONTEXT_WINDOW"]),"maxTokens":16384,
            "input":["text","image"] if env.get("CSBOT_VISION")=="1" else ["text"],
        }
        if non_reasoning:
            model_profile["reasoningEfforts"]=False
        else:
            model_profile["reasoningEfforts"]={"off":"low","low":"low","medium":"medium",
                                               "high":"high","xhigh":"xhigh","max":"max"}
        provider_profile={
            "apiKeyEnv":"OPENAI_API_KEY",
            "api":"openai-responses",
            "baseURL":env.get("CSBOT_OPENAI_BASE_URL",""),
            "streamIdleTimeoutMs":120000,
            "models":[model_profile],
        }
        if not non_reasoning:
            provider_profile["reasoning"]="medium" if env.get("CSBOT_THINKING")=="1" else "low"
        if fallback_enabled:
            # Native dsh-llm-retry would otherwise retry a dead proxy five times
            # (~90s). Retry only the two cheap transient shapes once, then let
            # the step-level hook move the turn to deepseek-flash.
            if env.get("CSBOT_OPENAI_PROBE")=="1":
                provider_profile["retryPolicy"]={"mode":"normal","maxRetries":0}
            else:
                provider_profile["retryPolicy"]={
                    "mode":"normal","maxRetries":1,
                    "retryableCodes":["EMPTY_RESPONSE","SERVER"],
                    "backoff":{"initialDelayMs":500,"maxDelayMs":1000,"jitterRatio":0.1},
                }
        profile.append({"insert":[
            {"id":"llm-pi-ai","name":"@deepseek-ai/dsh-llm-pi-ai",
             "config":{"providers":{"openai":provider_profile}}}
        ]})
    if env.get("CSBOT_WEB_ENABLED")=="1":
        profile.append({"insert":[
            {"id":"web","name":"@deepseek-ai/dsh-web","config":{
                "searchProvider":"deepseek-official","fetchProvider":"csbot-public"}},
            {"id":"web-search-deepseek","name":"@deepseek-ai/dsh-web-search-deepseek","config":{
                "apiKeyEnv":"CSBOT_SEARCH_API_KEY","baseURL":env["CSBOT_SEARCH_URL"],
                "model":env["CSBOT_SEARCH_MODEL"],"maxTokens":2048,"maxUses":2}},
            {"id":"web-fetch-http","name":"@deepseek-ai/dsh-web-fetch-http","config":{
                "maxResponseBytes":500000,"maxBodyChars":300000,"timeoutMs":15000,"maxRedirects":3}},
            # This block is appended after `replace()`, so the local module path
            # must already be resolved here.
            {"id":"csbot-public-fetch","name":str(RUNTIME/"dsh/public-fetch.mjs"),"config":{
                "maxResponseBytes":500000,"maxBodyChars":300000,"timeoutMs":15000,"maxRedirects":3}},
            {"id":"tool-web","name":"@deepseek-ai/dsh-tool-web","config":{
                "searchMaxQueries":2,"searchMaxResults":6,"searchTimeoutMs":45000,
                "fetchTimeoutMs":18000,"fetchMaxOutputChars":300000}}
        ]})
    if env.get("CSBOT_SESSION_COMPRESSION") == "zstd" and env.get("CSBOT_SESSIONS_ROOT"):
        profile.append({
            "id": "sessions",
            "config": {
                "root": env["CSBOT_SESSIONS_ROOT"],
                "compression": "zstd",
            },
        })
    return profile


def web_environment(endpoint, api_key, *, search_url="", search_api_key=""):
    """Native search uses a separate Messages endpoint; never forward gateway keys elsewhere."""
    configured=(search_url or os.getenv("CS_AI_SEARCH_URL", "")).strip()
    official=urlsplit(endpoint).scheme=="https" and urlsplit(endpoint).hostname=="api.deepseek.com"
    if os.getenv("CS_AI_WEB_ENABLE", "1")=="0":return {}
    if not configured and not official:return {}
    search_url=configured or "https://api.deepseek.com/anthropic/v1"
    parsed=urlsplit(search_url)
    if parsed.scheme!="https" or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError("CS_AI_SEARCH_URL must be a trusted HTTPS Messages base without credentials/query")
    # Reuse a credential only on its existing HTTPS origin. Other providers need
    # an explicit, separate deployment credential and endpoint.
    same_origin=official and parsed.hostname=="api.deepseek.com" and parsed.port in (None,443)
    explicit_key=(search_api_key or os.getenv("CS_AI_SEARCH_API_KEY", "")).strip()
    key=explicit_key or (api_key if same_origin else "")
    if not key:raise ValueError("Search endpoint requires CS_AI_SEARCH_API_KEY")
    env={"CSBOT_WEB_ENABLED":"1","CSBOT_SEARCH_URL":search_url.rstrip('/'),
         "CSBOT_SEARCH_API_KEY":key,"CSBOT_SEARCH_MODEL":os.getenv("CS_AI_SEARCH_MODEL","deepseek-v4-flash"),
         "CSBOT_BROWSER_FETCH_ENABLED":("0" if os.getenv("CS_AI_BROWSER_FETCH_ENABLE","1").strip()=="0" else "1")}
    # GCP dials directly; CSBOT_DIRECT_EGRESS hard-disables the cross-border
    # loopback proxy even if .env.prod still carries it.
    proxy="" if os.getenv("CSBOT_DIRECT_EGRESS","").strip()=="1" else os.getenv("CS_AI_FETCH_PROXY_URL","http://127.0.0.1:7890").strip()
    if proxy:
        parsed=urlsplit(proxy)
        try: parsed.port
        except ValueError: raise ValueError("CS_AI_FETCH_PROXY_URL has an invalid port") from None
        if (parsed.scheme!="http" or parsed.hostname not in ("127.0.0.1","::1") or
                parsed.username or parsed.password or parsed.path not in ("","/") or parsed.query or parsed.fragment):
            raise ValueError("CS_AI_FETCH_PROXY_URL must be a loopback HTTP endpoint without credentials or a path")
        env["CSBOT_FETCH_PROXY_URL"]=proxy
    return env



def resolve_dsh_mode():
    """Read the DSH transport mode; the default keeps the one-shot subprocess."""
    mode=os.getenv("CS_AI_DSH_MODE","subprocess").strip().lower()
    if mode not in ("subprocess","daemon"):
        raise ValueError("CS_AI_DSH_MODE must be 'subprocess' or 'daemon'")
    return mode


def _daemon_token():
    """Read the control-plane credential without ever echoing it."""
    path=os.getenv("CS_AI_DSH_DAEMON_TOKEN_FILE","").strip()
    if path:
        try:
            return Path(path).read_text(encoding="utf-8").strip()
        except OSError:
            raise ValueError("DSH daemon token file is unreadable") from None
    token=os.getenv("CS_AI_DSH_DAEMON_TOKEN","").strip()
    if not token:
        raise ValueError("daemon mode requires CS_AI_DSH_DAEMON_TOKEN_FILE or CS_AI_DSH_DAEMON_TOKEN")
    return token


# Error-detail redaction for daemon/subprocess failures. The real cause has to
# survive (a bare "execution failed" makes lock and provider faults unreadable),
# while no credential, token or provider endpoint may ever reach a log line,
# `diagnostics`, or the exception text the service layer records.
_DAEMON_BEARER_RE = re.compile(r"Bearer\s+\S+", re.IGNORECASE)
_DAEMON_QUERY_SECRET_RE = re.compile(
    r"([?&](?:token|api_key|apikey|key|secret|password|auth)=)[^&\s\"'<>]+", re.IGNORECASE)
_DAEMON_USERINFO_RE = re.compile(r"(https?://)([^/\s:@]+):([^/\s@]+)@", re.IGNORECASE)
_DAEMON_PROVIDER_KEY_RE = re.compile(r"\b(?:sk|ds)-[A-Za-z0-9_-]{8,}\b")
_DAEMON_ERROR_LIMIT = 300
_DAEMON_SECRET_ENV = (
    "OPENAI_API_KEY", "DEEPSEEK_API_KEY", "CSBOT_SEARCH_API_KEY", "CS_AI_SEARCH_API_KEY",
    "CS_AI_AUX_API_KEY", "CS_AI_FALLBACK_API_KEY", "CS_AI_API_KEY", "CS_AI_DSH_DAEMON_TOKEN",
)


def _sanitize_daemon_error(raw, *, secrets=(), endpoints=()) -> str:
    """Return a bounded, credential-free summary of one DSH failure payload.

    `raw` may be a string, an exception, or a decoded JSON object. Known
    credentials and endpoints are replaced first (they are unambiguous), then
    defence-in-depth patterns catch a credential that only existed inside the
    message: `Bearer …`, `?token=…`, URL `user:pass@`, `sk-…`/`ds-…`.
    """
    if isinstance(raw, str):
        text = raw
    elif raw is None:
        text = ""
    else:
        try:
            text = json.dumps(raw, ensure_ascii=False, default=str)
        except (TypeError, ValueError):
            text = str(raw)
    for secret in (*secrets, *(os.getenv(name, "") for name in _DAEMON_SECRET_ENV)):
        # A value shorter than four characters cannot be a real credential and
        # replacing it would erase the cause we are trying to preserve.
        if isinstance(secret, str) and len(secret.strip()) >= 4:
            text = text.replace(secret.strip(), "[REDACTED]")
    text = _DAEMON_BEARER_RE.sub("Bearer [REDACTED]", text)
    text = _DAEMON_QUERY_SECRET_RE.sub(r"\1[REDACTED]", text)
    text = _DAEMON_USERINFO_RE.sub(r"\1[REDACTED]:[REDACTED]@", text)
    text = _DAEMON_PROVIDER_KEY_RE.sub("[REDACTED]", text)
    for endpoint in endpoints:
        if isinstance(endpoint, str) and endpoint.strip():
            text = text.replace(endpoint.strip(), "[MODEL_ENDPOINT]")
    return " ".join(text.split())[:_DAEMON_ERROR_LIMIT]


class _LocalRpcHost:
    """Loopback HTTP RPC endpoint carrying one daemon turn's host callbacks.

    The resident DSH host cannot pipe RPC over stdin, so each turn opens its own
    random-port server protected by an unguessable per-turn bearer token. The
    handler body is the same `dispatch_rpc` the subprocess transport uses.
    """
    def __init__(self, dispatch):
        self._dispatch=dispatch
        self._token=secrets.token_urlsafe(32)
        self._server=None
        self._thread=None
        self.url=""

    @property
    def token(self):
        return self._token

    def start(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        loop=asyncio.get_running_loop()
        dispatch=self._dispatch
        token=self._token

        class Handler(BaseHTTPRequestHandler):
            protocol_version="HTTP/1.1"
            def log_message(self,*args):
                return
            def _reply(self,status,payload):
                body=json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type","application/json")
                self.send_header("Content-Length",str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            def do_POST(self):
                if self.path!="/rpc":
                    return self._reply(404,{"error":"not_found"})
                if not hmac.compare_digest(self.headers.get("Authorization",""),f"Bearer {token}"):
                    return self._reply(401,{"error":"unauthorized"})
                try:
                    length=int(self.headers.get("Content-Length") or 0)
                    if length<0 or length>2_000_000:
                        return self._reply(413,{"error":"too_large"})
                    body=json.loads(self.rfile.read(length) or b"{}")
                except (ValueError,OSError):
                    return self._reply(400,{"error":"invalid_json"})
                future=asyncio.run_coroutine_threadsafe(dispatch(body),loop)
                try:
                    reply=future.result(timeout=300)
                except Exception as exc:
                    reply={"id":body.get("id") if isinstance(body,dict) else None,
                           "error":type(exc).__name__}
                return self._reply(200,reply)

        server=ThreadingHTTPServer(("127.0.0.1",0),Handler)
        server.daemon_threads=True
        self._server=server
        self._thread=threading.Thread(target=server.serve_forever,name="csbot-dsh-rpc",daemon=True)
        self._thread.start()
        self.url=f"http://127.0.0.1:{server.server_address[1]}/rpc"
        return self

    def stop(self):
        server,self._server=self._server,None
        if server is not None:
            server.shutdown()
            server.server_close()


async def _run_daemon_turn(*, scope, text, context, remember, guard, compact, run_id,
                           on_event, on_started, session_title, usage_scene, thinking, vision,
                           provider, model, system_prompt, fallback_enabled, fallback_provider,
                           fallback_model, aux_provider, aux_model, image_gen_enabled, workspace,
                           paths, authorized_image_paths, image_views, dispatch_rpc, report_usage,
                           usage_events, fallback_state, breaker, route_mode, route_decision, probe_lease,
                           memory_scope_workspace, read_only_memory, diagnostics,
                           api_key, effective_api_key, original_model, model_endpoint,
                           browser_fetch_enabled=False, image_send_enabled=False,
                           html_render_enabled=False):
    """Drive one turn against the resident DSH Web host over loopback HTTP.

    All host-side capabilities (Python sandbox, image generation, output guard)
    are executed by this process through the per-turn RPC server, so the daemon
    never gains database, filesystem or network reach beyond the request.
    """
    try:
        import httpx
    except ImportError:
        raise ValueError("daemon mode requires the httpx dependency") from None
    base=(os.getenv("CS_AI_DSH_DAEMON_URL","http://127.0.0.1:32151").strip()
          or "http://127.0.0.1:32151").rstrip("/")
    parsed=urlsplit(base)
    if (parsed.scheme!="http" or parsed.hostname not in ("127.0.0.1","::1","localhost")
            or parsed.username or parsed.password or parsed.path not in ("","/")
            or parsed.query or parsed.fragment):
        raise ValueError("CS_AI_DSH_DAEMON_URL must be a loopback HTTP endpoint without credentials or a path")
    daemon_token=_daemon_token()
    headers={"Authorization":f"Bearer {daemon_token}"}

    def _detail(raw):
        """One sanitized, bounded failure summary for logs/diagnostics/exceptions."""
        return _sanitize_daemon_error(raw,secrets=(api_key,effective_api_key,daemon_token),
                                      endpoints=(model_endpoint,))

    rpc_host=_LocalRpcHost(dispatch_rpc).start()
    started_reported=[False]

    if read_only_memory and memory_scope_workspace:
        # The birthday turn runs with the group workspace as its session cwd, so
        # DATA.md/CSQAQ.md/SOURCE.md must be readable there. Only fill gaps: an
        # existing main-group SOURCE.md is never overwritten, and the next normal
        # group turn rebuilds its own snapshot as usual.
        borrow=Path(memory_scope_workspace)
        borrow.mkdir(parents=True,exist_ok=True)
        os.chmod(borrow,0o700)
        for name in ("DATA.md","CSQAQ.md","SOURCE.md"):
            source=(RUNTIME/name) if name in ("DATA.md","CSQAQ.md") else (workspace/name)
            target=borrow/name
            if source.is_file() and not target.exists():
                shutil.copyfile(source,target)
                try: os.chmod(target,0o600)
                except OSError: pass
        # Keep this turn's own freshly written docs explicitly authorized too;
        # `read("SOURCE.md")` resolves against the session cwd, but an absolute
        # path to the turn's snapshot must still pass the guard.
        for name in ("DATA.md","CSQAQ.md","SOURCE.md"):
            own=workspace/name
            if own.is_file():
                paths.add(str(own))

    async def mark_started():
        if started_reported[0]:
            return
        started_reported[0]=True
        if on_started:
            await on_started()

    request={
        "runId": run_id or str(uuid4()), "scope": scope, "sessionId": f"csbot-{scope}",
        "workspace": str(workspace), "title": session_title, "text": text, "context": context,
        "systemPrompt": system_prompt, "remember": remember,
        "readOnlyMemory": read_only_memory, "memoryScopeWorkspace": memory_scope_workspace,
        "guard": guard, "readPaths": list(paths), "imageReadPaths": list(authorized_image_paths),
        "provider": provider, "model": model, "thinking": thinking, "vision": vision,
        "imageGenEnabled": image_gen_enabled, "imageSendEnabled": bool(image_send_enabled),
        "fallbackEnabled": fallback_enabled,
        "fallbackActive": bool(fallback_state["active"]),
        "fallbackProvider": fallback_provider, "fallbackModel": fallback_model,
        "auxProvider": aux_provider, "auxModel": aux_model,
        "usageScene": usage_scene, "compact": compact,
        "browserFetchEnabled": bool(browser_fetch_enabled),
        "htmlRenderEnabled": bool(html_render_enabled),
        "rpcUrl": rpc_host.url, "rpcToken": rpc_host.token,
    }

    async def steer(value):
        try:
            async with httpx.AsyncClient(timeout=15.0,trust_env=False) as client:
                response=await client.post(f"{base}/turns/{request['runId']}/steer",
                                           json={"text":value},headers=headers)
                if response.status_code!=200:
                    raise ValueError
                return bool(response.json().get("accepted"))
        except (httpx.HTTPError,ValueError):
            raise ValueError('补充的投递状态尚未确认，请查看当前回复；未自动重复提交') from None

    result=None
    async with LIVE_SLOTS:
        artifacts=workspace/"artifacts"
        if artifacts.is_dir():
            for path in artifacts.iterdir():
                if path.is_file() and not path.is_symlink():
                    path.unlink()
        if run_id:
            ACTIVE[run_id]=steer
        try:
            async with asyncio.timeout(660):
                async with httpx.AsyncClient(
                    timeout=httpx.Timeout(connect=10.0,read=660.0,write=30.0,pool=10.0),
                    trust_env=False,
                ) as client:
                    async with client.stream("POST",f"{base}/turns",json=request,headers=headers) as response:
                        if response.status_code!=200:
                            # The daemon's rejection body carries the real cause
                            # (lock conflict, bad payload); it is sanitized, logged
                            # and forwarded to diagnostics instead of being dropped.
                            body=await response.aread()
                            try:
                                decoded=json.loads(body or b"{}")
                            except ValueError:
                                decoded=body.decode(errors="replace")
                            if isinstance(decoded,dict):
                                detail=_detail(decoded.get("error",decoded))
                            else:
                                detail=_detail(decoded)
                            logger.error("DSH daemon rejected the turn (HTTP %s, run_id=%s, session=%s): %s",
                                         response.status_code,request["runId"],request["sessionId"],detail or "no detail")
                            if diagnostics:
                                diagnostics({"http_status":response.status_code,"error":detail,
                                             "run_id":request["runId"],"session_id":request["sessionId"]})
                            raise RuntimeError(f"DSH daemon rejected the turn (HTTP {response.status_code}): {detail}" if detail else f"DSH daemon rejected the turn (HTTP {response.status_code})")
                        async for line in response.aiter_lines():
                            line=line.strip()
                            if not line:
                                continue
                            try:
                                event=json.loads(line)
                            except ValueError:
                                continue
                            kind=event.get("type")
                            if kind=="started":
                                await mark_started()
                            elif kind=="trace":
                                if on_event:
                                    for item in event.get("events") or []:
                                        on_event(item)
                            elif kind=="usage":
                                await report_usage(normalize_dsh_usage(event))
                            elif kind=="fallback":
                                # A mid-turn switch trips the shared breaker at once
                                # so the next turn skips the dead proxy.
                                fallback_state["event"]=event
                                summary=None
                                if breaker is not None:
                                    summary=breaker.record_failure(
                                        code=str(event.get("code") or "UNKNOWN"),
                                        reason=str(event.get("reason") or ""),
                                        lease_id=probe_lease,
                                        secrets=(api_key,effective_api_key,
                                                 os.getenv("DEEPSEEK_API_KEY",""),
                                                 os.getenv("CSBOT_SEARCH_API_KEY","")))
                                logger.warning("DSH 轮内已切换纯文本兜底（code=%s, to=%s, tripped=%s）",
                                               str(event.get("code") or "UNKNOWN"),
                                               str(event.get("toModel") or model),
                                               bool(summary and summary.get("tripped")))
                            elif kind=="complete":
                                result=event
                            elif kind=="error":
                                detail=_detail(event.get("error"))
                                logger.error("DSH daemon execution failed (run_id=%s, session=%s): %s",
                                             request["runId"],request["sessionId"],detail or "unknown error")
                                if diagnostics:
                                    diagnostics({"error":detail or "unknown error",
                                                 "run_id":request["runId"],"session_id":request["sessionId"]})
                                raise RuntimeError(f"DSH daemon execution failed: {detail}" if detail else "DSH daemon execution failed")
            if result is None:
                raise RuntimeError("DSH daemon returned no durable result")
            if result.get("reason",{}).get("kind")!="completed":
                reason_detail=_detail(json.dumps(result.get("reason",{}),ensure_ascii=False))
                logger.error("DSH daemon turn did not complete (run_id=%s, session=%s): %s",
                             request["runId"],request["sessionId"],reason_detail or "no reason")
                if diagnostics:
                    diagnostics({"reason":reason_detail})
                raise RuntimeError("DSH turn did not complete")
            result["usage"]=usage_events
            if breaker is not None and route_mode in ("primary","probe") and fallback_state["event"] is None:
                transition=breaker.record_success(lease_id=probe_lease)
                if transition.get("recovered"):
                    logger.info("OpenAI 半开探测成功，熔断器已恢复 CLOSED")
            if fallback_state["active"]:
                result["fallback"]={"used":True,"mode":"circuit_open_fallback",
                                    "from_provider":"openai","from_model":original_model,
                                    "provider":provider,"model":model,
                                    "code":(route_decision or {}).get("reason_code") or "CIRCUIT_OPEN"}
            elif fallback_state["event"] is not None:
                result["fallback"]={"used":True,"mode":"mid_turn_fallback",
                                    "from_provider":"openai","from_model":original_model,
                                    "provider":str(fallback_state["event"].get("toProvider") or provider),
                                    "model":str(fallback_state["event"].get("toModel") or model),
                                    "code":str(fallback_state["event"].get("code") or "")}
            else:
                result["fallback"]={"used":False,
                                    "mode":"primary" if provider=="openai" else "native",
                                    "provider":provider,"model":model}
            return result
        finally:
            if run_id:
                ACTIVE.pop(run_id,None)
            rpc_host.stop()
            for view in image_views:
                view.unlink(missing_ok=True)


async def run_dsh(*, scope: str, text: str, context: str, model: str, endpoint: str,
                  api_key: str, dispatch, read_paths=(), remember=True,
                  vision=False, thinking=False, state_root: Path | None=None, diagnostics=None, guard=None, legacy_memory="", compact=False,
                  run_id=None,on_event=None,on_images=None,on_started=None,memory_only=False,memory_check_titles=(),memory_actions=(),
                  openai_proxy_url: str | None=None, image_model: str | None=None,
                  search_url: str="", search_api_key: str="", enable_image_gen: bool | None=None,
                  enable_image_send: bool | None=None,
                  aux_url: str="", aux_api_key: str="", aux_model: str="",
                  on_usage=None, memory_source_dir: Path | None=None,
                  read_only_memory: bool=False, usage_scene: str="",
                  circuit_breaker: OpenAICircuitBreaker | None=None, session_title: str="",
                  files_dir: Path | None=None, base_persona: str="auto"):
    from .sandbox import ScriptSandbox
    dsh_mode=resolve_dsh_mode()
    use_openai=is_openai_endpoint(endpoint)
    effective_image_model=(image_model if image_model is not None
                           else os.getenv("CS_AI_IMAGE_MODEL", DEFAULT_IMAGE_MODEL)).strip()
    # Layer 1: process-wide OpenAI circuit breaker. Native DeepSeek turns and
    # offline memory maintenance never consult it.
    breaker=None
    fallback_route=None
    route_decision=None
    route_mode="native" if not use_openai else "primary"
    effective_endpoint=endpoint
    effective_api_key=api_key
    effective_provider="openai" if use_openai else "deepseek-official"
    effective_model=model
    if use_openai and not memory_only:
        fallback_route=resolve_openai_fallback(endpoint,aux_url=aux_url,aux_api_key=aux_api_key,
                                               aux_model=aux_model,search_url=search_url,
                                               search_api_key=search_api_key)
        if fallback_route is not None:
            breaker=circuit_breaker or openai_circuit_breaker()
            route_decision=breaker.acquire()
            route_mode=route_decision["mode"]
            if route_mode=="probe":
                logger.info("OpenAI 半开探测放行：本轮单请求探测主通道（目标兜底 %s）",
                            fallback_route["model"])
            elif route_mode=="fallback":
                # Trip-open fast path: never spend the connect timeout again.
                logger.warning("OpenAI 主通道熔断中，本轮直走兜底 %s（剩余冷却 %.1fs，上次故障 %s）",
                               fallback_route["model"],
                               route_decision["remaining_cooldown_seconds"],
                               route_decision["reason_code"] or "CIRCUIT_OPEN")
                effective_endpoint=fallback_route["base_url"]
                effective_api_key=fallback_route["api_key"]
                effective_provider=fallback_route["provider"]
                effective_model=fallback_route["model"]
                vision=False
    fallback_active=route_mode=="fallback"
    probe_lease=(route_decision or {}).get("lease_id")
    # Sending a picture is a text-model capability: it survives the deepseek-flash
    # fallback (charts, already-authorized group images) and never spends the
    # generate_image budget. Memory-only turns and non-delivery channels stay off.
    image_send_enabled=bool(not memory_only and on_images is not None
                            and enable_image_send is not False)
    # HTML → PNG rendering stays available during the text-only fallback; it is
    # disabled only for offline memory maintenance or an explicit operator switch.
    html_render_enabled=bool(not memory_only
                             and os.getenv("CS_AI_HTML_RENDER_ENABLE","1").strip()!="0")
    try:
        if fallback_active:
            image_gen_enabled=False
        elif use_openai:
            image_gen_enabled=bool(not memory_only and enable_image_gen is not False and effective_image_model)
        else:
            image_gen_enabled=bool(enable_image_gen is True and effective_image_model)
        with source_snapshot() if not memory_only else nullcontext(None) as code_snapshot:
            root=(state_root or Path(os.getenv("CS_AI_STATE_DIR","data/ai"))).resolve()/"scopes"/scope
            workspace=root/"workspace"
            workspace.mkdir(parents=True,exist_ok=True)
            # Generated scratch artifacts live for one turn. Chat thumbnails and
            # normalized DSH previews retain their separate persistence policy.
            artifacts=workspace/'artifacts'
            image_views=[]
            os.chmod(root,0o700)
            # 群文件下载目录：每轮独立（service.py 用 TemporaryDirectory 创建），
            # 这里再清一次残留并放开只读挂载所需的目录权限。
            if files_dir is not None:
                files_dir=Path(files_dir)
                files_dir.mkdir(parents=True,exist_ok=True)
                try: os.chmod(files_dir,0o755)
                except OSError: pass
                for stale in files_dir.iterdir():
                    if stale.is_file() and not stale.is_symlink():
                        stale.unlink(missing_ok=True)
            for filename in ("DATA.md","CSQAQ.md"):
                source=RUNTIME/filename
                if source.is_file(): shutil.copyfile(source,workspace/filename)
            # Explicit UTF-8: DSH's read tool rejects non-UTF-8 text, and the
            # Windows default code page is not UTF-8.
            (workspace/"SOURCE.md").write_text(code_snapshot.guide if code_snapshot else "本次离线记忆维护未开放源码。\n", encoding="utf-8")
            if memory_source_dir is not None and dsh_mode!="daemon":
                # Mount a point-in-time copy of the source group's Mneme database;
                # the live group memory is never opened for writing by this turn.
                # In daemon mode the read-only borrow is served by Mneme's own
                # `workspace_scope` filter instead of a per-turn database copy.
                _snapshot_memory_dir(Path(memory_source_dir), root/"memory")
            executable=_resolve_dsh_command()
            # No bot, database, SSH, proxy, or unrelated provider secrets inherited.
            if fallback_active:
                context_window=str(fallback_route["context_window"])
            else:
                context_window=os.getenv("CS_AI_CONTEXT_WINDOW") or ("131072" if use_openai else "65536")
            # Persona follows the *final* route: an OpenAI breaker fallback to
            # DeepSeek must switch the dragon persona back to the fish one.
            active_base_persona=resolve_base_persona(base_persona,provider=effective_provider,model=effective_model)
            if fallback_active and active_base_persona=="fish" and context:
                context=context.replace(TURN_STYLE_HINTS["dragon"], TURN_STYLE_HINTS["fish"])
                context=context.replace('"base_persona_this_turn": "dragon"', '"base_persona_this_turn": "fish"')
            system_prompt=build_system_prompt(active_base_persona)+f"\n当前接入的模型标识是 {effective_model}；问到具体型号时以此为准，不猜测其他版本。\n"
            if fallback_active:
                # Honest capability downgrade: no original-image access, no image tools.
                system_prompt+=(
                    "\n【本轮降级说明】OpenAI 主通道近期连续失败，本轮已自动切换到国内直连的纯文本模型 "
                    f"{effective_model}，以先保证回复可用。请如实告知用户当前模型已降级；"
                    "你没有生图/改图能力，也没有看过本轮之前对话中的原图，不要假装看过图片或已经生成图片。"
                    "机器人数据截图可改用 csdata.image(id) 读取文本 metadata；统计图表仍可用 execute_python + matplotlib；"
                    "统计图表（execute_python）与历史群图仍可调用 send_image 发送，render_html_image 渲染 HTML 长图仍可用"
                    "（经 send_image 发送），仅禁用 generate_image 与 read_image。"
                    "本轮不要调用 generate_image 或 read_image。\n")
            env=_child_env(root)
            env.update({"DSH_HOME":str(root/"harness"),
                 "DSH_CONTEXT_WINDOW":context_window,
                 "DSH_SYSTEM_PROMPT":system_prompt,"CSBOT_MODEL":effective_model,
                 "CSBOT_MEMORY_DIR":str(root/"memory"),"CSBOT_WORKSPACE":str(workspace),
                 "CSBOT_BRIDGE":str(RUNTIME/"dsh/bridge.mjs"),"CSBOT_REMEMBER":"1" if remember else "0",
                 "CSBOT_VISION":"1" if vision else "0","CSBOT_THINKING":"1" if thinking else "0",
                 "NODE_OPTIONS":"--max-old-space-size=256"})
            sessions_dir = root / "harness" / "sessions"
            session_compression = os.getenv("CS_AI_SESSION_COMPRESSION", "").strip().lower()
            if not session_compression and sessions_dir.is_dir():
                try:
                    if any(sessions_dir.rglob("*.jsonl.zstd")):
                        session_compression = "zstd"
                except OSError:
                    pass
            if session_compression == "zstd":
                env["CSBOT_SESSION_COMPRESSION"] = "zstd"
                env["CSBOT_SESSIONS_ROOT"] = str(sessions_dir)
            if read_only_memory:
                # Read-only group memory snapshot: retrieval only, never distill.
                env["CSBOT_MEMORY_READONLY"]="1"
                env["CSBOT_REMEMBER"]="0"
            if usage_scene:
                env["CSBOT_USAGE_SCENE"]=usage_scene.strip()
            if fallback_active:
                env["CSBOT_FALLBACK_ACTIVE"]="1"
                env["CSBOT_PRIMARY_MODEL"]=model
                env["CSBOT_FALLBACK_REASON_CODE"]=route_decision["reason_code"] or "CIRCUIT_OPEN"
            if use_openai and not fallback_active:
                env["CSBOT_PROVIDER"]="openai"
                env["OPENAI_API_KEY"]=api_key
                env["CSBOT_OPENAI_BASE_URL"]=normalize_openai_base_url(endpoint)
                llm_proxy=resolve_openai_proxy(endpoint,openai_proxy_url)
                if llm_proxy:
                    env["CSBOT_LLM_PROXY_URL"]=llm_proxy
                    env["CSBOT_LLM_PROXY_HOST"]=(urlsplit(endpoint.strip()).hostname or "").lower()
                # Side channel is resolved before the profile is rendered; without a
                # DeepSeek credential everything degrades to the primary channel.
                if not memory_only:
                    aux=resolve_deepseek_aux(endpoint,aux_url=aux_url,aux_api_key=aux_api_key,
                                             aux_model=aux_model,search_url=search_url,
                                             search_api_key=search_api_key)
                    if aux is not None:
                        env["DEEPSEEK_API_KEY"]=aux["api_key"]
                        env["DEEPSEEK_BASE_URL"]=aux["base_url"]
                        env["CSBOT_AUX_PROVIDER"]=aux["provider"]
                        env["CSBOT_AUX_MODEL"]=aux["model"]
                        env["CSBOT_AUX_CONTEXT_WINDOW"]=os.getenv("CS_AI_AUX_CONTEXT_WINDOW","65536")
                if fallback_route is not None and not memory_only:
                    # Layer 2: arm the in-turn step-level fallback. The aux channel
                    # already owns DEEPSEEK_* when it resolved; never overwrite it.
                    env.setdefault("DEEPSEEK_API_KEY",fallback_route["api_key"])
                    env.setdefault("DEEPSEEK_BASE_URL",fallback_route["base_url"])
                    env["CSBOT_FALLBACK_PROVIDER"]=fallback_route["provider"]
                    env["CSBOT_FALLBACK_MODEL"]=fallback_route["model"]
                    env["CSBOT_FALLBACK_CONTEXT_WINDOW"]=str(fallback_route["context_window"])
                    env["CSBOT_OPENAI_CONNECT_TIMEOUT_MS"]=str(resolve_openai_connect_timeout_ms())
                    if route_mode=="probe":
                        # Half-open probe must fail fast: a 15s proxy hang plus
                        # native retries would defeat the single-probe lease.
                        env["CSBOT_OPENAI_PROBE"]="1"
            else:
                env["DEEPSEEK_API_KEY"]=effective_api_key
                env["DEEPSEEK_BASE_URL"]=effective_endpoint
                env["CSBOT_PROVIDER"]="deepseek-official"
            if image_gen_enabled:
                env["CSBOT_IMAGE_GEN_ENABLED"]="1"
            if image_send_enabled:
                env["CSBOT_IMAGE_SEND_ENABLED"]="1"
            env["CSBOT_HTML_RENDER_ENABLED"]="1" if html_render_enabled else "0"
            if not memory_only: env.update(web_environment(effective_endpoint,effective_api_key,search_url=search_url,search_api_key=search_api_key))
            def _redact(value):
                # Diagnostics are crash forensics only: neither side-channel keys nor
                # the DeepSeek endpoint may ever appear in an operational log.
                text=str(value)
                for secret in (api_key,effective_api_key,env.get("OPENAI_API_KEY",""),
                               env.get("DEEPSEEK_API_KEY",""),env.get("CSBOT_SEARCH_API_KEY","")):
                    secret=str(secret or "").strip()
                    if secret: text=text.replace(secret,"[REDACTED]")
                for target in (endpoint,effective_endpoint,env.get("DEEPSEEK_BASE_URL","")):
                    target=str(target or "").strip()
                    if target: text=text.replace(target,"[MODEL_ENDPOINT]")
                return text
            paths=set(map(str,read_paths))
            if code_snapshot: paths.update(code_snapshot.files)
            # Reference images an edit may re-upload are tracked apart from plain
            # readable paths: only real image bytes the user could legitimately
            # supply this turn (chat images, avatars, generated results) qualify.
            authorized_image_paths: set[str]=set()
            def _register_image_path(raw):
                if raw is None: return
                try:
                    text=str(raw).strip()
                    if not text: return
                    cand=Path(text)
                    if cand.is_symlink() or not cand.is_file(): return
                    if image_suffix(cand) is None: return
                    authorized_image_paths.add(str(cand.resolve()))
                except (OSError, ValueError):
                    return
            for item in read_paths: _register_image_path(item)
            async def gateway(request):
                result=await dispatch(request)
                if request.get("method")=="image" or (request.get('method')=='call' and request.get('name')=='member_avatar'):
                    result=readable_image_view(result,artifacts,image_views)
                    for field in ("full_path","thumbnail_path"):
                        if result.get(field):
                            paths.add(result[field])
                            _register_image_path(result[field])
                elif request.get('method')=='call' and request.get('name')=='download_group_file':
                    result=authorize_download_group_file(
                        result,artifacts,paths,image_views,_register_image_path)
                elif request.get('method')=='call' and request.get('name')=='read_forward':
                    authorize_forward_media(result,paths,_register_image_path)
                return result
            sandbox=ScriptSandbox(gateway,workspace/"artifacts",source_root=code_snapshot.root if code_snapshot else None,
                                  files_root=files_dir)
            # One host-side RPC dispatcher serves both transports: stdin/stdout for
            # the one-shot subprocess, and a loopback HTTP server for the resident
            # daemon. Tool execution, image generation and output guarding exist
            # exactly once, regardless of which transport drives the turn.
            rpc_slots=asyncio.Semaphore(1)
            # Two independent budgets: generating spends OpenAI money and stays
            # capped at 4, while sending is free and capped at the QQ-friendly
            # 10 images / 40 MiB per turn.
            generated_images=0
            sent_images=0
            sent_image_bytes=0
            browser_fetch_calls=0
            html_render_calls=0
            issue_report_calls=0
            # Capability stays off for memory-only turns and when the operator
            # disabled it; it survives a deepseek-flash fallback (text-only tool).
            browser_fetch_enabled=bool(not memory_only and env.get("CSBOT_WEB_ENABLED")=="1"
                                       and env.get("CSBOT_BROWSER_FETCH_ENABLED")!="0")
            usage_events=[]
            fallback_state={"event":None,"active":fallback_active}
            async def report_usage(item):
                if not item: return
                usage_events.append(item)
                if on_usage is None: return
                try:
                    pending=on_usage(item)
                    if inspect.isawaitable(pending): await pending
                except Exception: pass
            async def dispatch_rpc(event):
                nonlocal generated_images, sent_images, sent_image_bytes, browser_fetch_calls, html_render_calls, issue_report_calls
                async with rpc_slots:
                    try:
                        if event['method']=='guard_output' and guard is not None:
                            value=await guard(event['text'])
                        elif event['method']=='execute_python':
                            value=await sandbox.run(event['code'])
                            paths.update(value.get('artifacts',[]))
                            for artifact in value.get('artifacts',[]): _register_image_path(artifact)
                            # Exporting a file no longer implies delivering it:
                            # the model must call send_image explicitly.
                            if value.get('deliver_images'):
                                value['note']=('csdata.artifact 仅导出本地文件，不会自动发送；'
                                               '请调用 send_image 传入 artifacts 中的路径发送给用户。')
                        elif event['method']=='csqaq_api':
                            if memory_only:
                                raise ValueError('CSQAQ API 在离线记忆维护轮次不可用')
                            # The RPC envelope already uses `method` for the
                            # bridge verb; the tool's HTTP verb travels as
                            # `apiMethod` to avoid that name collision.
                            value=await csqaq_api_call(
                                method=event.get('apiMethod','GET'),
                                path=event.get('path',''),
                                params=event.get('params'),
                                body=event.get('body'))
                        elif event['method']=='generate_image':
                            if fallback_state["event"] is not None or fallback_state["active"]:
                                # A step retried on deepseek-flash may still hold
                                # the old OpenAI tool schema: never spend a request
                                # after the turn already moved channels.
                                raise ValueError('OpenAI 主通道本轮已临时故障并切换到纯文本兜底，当前无法生成或修改图片；请如实告知用户，不要重复调用。')
                            if not image_gen_enabled:
                                raise ValueError('image generation is not enabled')
                            if generated_images>=4:
                                raise ValueError('每轮最多生成 4 张图片')
                            value=await generate_openai_image(
                                prompt=event.get('prompt',''),api_key=api_key,endpoint=endpoint,
                                artifacts_dir=workspace/'artifacts',model=effective_image_model,
                                proxy_url=openai_proxy_url,
                                size=str(event.get('size') or '1024x1024'),
                                quality=str(event.get('quality') or 'medium'),
                                background=str(event.get('background') or 'auto'),
                                caption=str(event.get('caption') or ''),
                                image_paths=event.get('image_paths'),
                                allowed_image_paths=authorized_image_paths,
                                workspace=workspace)
                            artifact_file=value['file_path']
                            paths.add(artifact_file)
                            _register_image_path(artifact_file)
                            generated_images+=1
                            # Keep the normalized usage out of the model-visible
                            # reply while still recording it for this turn.
                            await report_usage(value.pop('usage', None))
                        elif event['method']=='send_image':
                            if not image_send_enabled or on_images is None:
                                raise ValueError('image sending is not enabled')
                            prepared=prepare_send_images(
                                event.get('images'),
                                allowed_image_paths=authorized_image_paths,
                                workspace=workspace,
                                already_sent_count=sent_images,
                                already_sent_bytes=sent_image_bytes)
                            persisted=await on_images(
                                [{'path':item['path'],'caption':item['caption']}
                                 for item in prepared])
                            sent_images+=len(prepared)
                            sent_image_bytes+=sum(item['bytes'] for item in prepared)
                            if persisted:
                                for path in persisted:
                                    if not path: continue
                                    # Re-authorize the archived copy so "edit the
                                    # image I just sent" keeps working turn to turn.
                                    paths.add(str(path))
                                    _register_image_path(path)
                            value={
                                "ok": True,
                                "count": len(prepared),
                                "remaining_budget": MAX_SEND_IMAGES_PER_TURN-sent_images,
                                "sent": [
                                    {
                                        "file_path": (str(persisted[idx])
                                                      if persisted and idx<len(persisted) and persisted[idx]
                                                      else item["path"]),
                                        "format": item["format"],
                                        "width": item["width"],
                                        "height": item["height"],
                                        "bytes": item["bytes"],
                                        "caption": item["caption"],
                                    }
                                    for idx,item in enumerate(prepared)
                                ],
                            }
                        elif event['method']=='render_html_image':
                            if not html_render_enabled:
                                raise ValueError('HTML rendering is not enabled')
                            normalized=validate_html_render_request(
                                html=event.get('html'),html_path=event.get('html_path'),
                                width=event.get('width',DEFAULT_WIDTH),
                                height=event.get('height'),
                                full_page=event.get('full_page',True),
                                device_scale_factor=event.get('device_scale_factor',DEFAULT_DEVICE_SCALE_FACTOR),
                                wait_ms=event.get('wait_ms',DEFAULT_WAIT_MS))
                            if html_render_calls>=MAX_HTML_RENDERS_PER_TURN:
                                raise ValueError(
                                    'HTML render budget exhausted '
                                    f'(at most {MAX_HTML_RENDERS_PER_TURN} renders per turn).')
                            html_path_value=normalized['html_path']
                            if html_path_value is not None:
                                # Fail-closed second check: reject URLs/symlinks and
                                # accept only this turn's workspace or authorized
                                # read paths as a regular UTF-8 HTML file <= 1 MiB.
                                if str(html_path_value).lower().startswith(('http://','https://')):
                                    raise ValueError('html_path must be a local file path, not a URL')
                                target=Path(html_path_value)
                                if not target.is_absolute():
                                    target=workspace/html_path_value
                                if _is_link(Path(target)):
                                    raise ValueError('html_path must not be a symlink')
                                try:
                                    resolved=target.resolve(strict=True)
                                except (OSError,ValueError):
                                    raise ValueError('html_path is unavailable') from None
                                allowed={workspace.resolve()}
                                for item in paths:
                                    try: allowed.add(Path(item).resolve())
                                    except (OSError,ValueError): pass
                                if not any(resolved==root or root in resolved.parents for root in allowed):
                                    raise ValueError('html_path is outside the authorized workspace')
                                try:
                                    if not resolved.is_file() or resolved.stat().st_size>MAX_HTML_FILE_BYTES:
                                        raise ValueError('html_path must be a readable regular file <= 1 MiB')
                                except OSError:
                                    raise ValueError('html_path is unavailable') from None
                                html_path_value=str(resolved)
                            html_render_calls+=1
                            value=await render_html_to_image(
                                artifacts_dir=workspace/'artifacts',
                                html=normalized['html'],html_path=html_path_value,
                                width=normalized['width'],height=normalized['height'],
                                full_page=normalized['full_page'],
                                device_scale_factor=normalized['device_scale_factor'],
                                wait_ms=normalized['wait_ms'])
                            paths.add(value['file_path'])
                            _register_image_path(value['file_path'])
                        elif event['method']=='report_issue':
                            # Validate before spending one of the two reports:
                            # strict-schema blank/null optionals normalize to
                            # omitted, while malformed calls cost no budget.
                            normalized=validate_issue_report_request(
                                summary=event.get('summary'), details=event.get('details'),
                                tool_name=event.get('tool_name'), severity=event.get('severity'))
                            if issue_report_calls>=MAX_ISSUE_REPORTS_PER_TURN:
                                raise ValueError(
                                    'Issue report budget exhausted '
                                    f'(at most {MAX_ISSUE_REPORTS_PER_TURN} reports per turn).')
                            issue_report_calls+=1
                            value=await asyncio.to_thread(
                                report_issue,
                                summary=normalized['summary'], details=normalized['details'],
                                tool_name=normalized['tool_name'], severity=normalized['severity'],
                                scope=scope, run_id=run_id or 'unknown')
                        elif event['method']=='web_fetch_browser':
                            # Second line of the shared web budget: the Node guard
                            # also counts all four web tools per turn.
                            if not browser_fetch_enabled:
                                raise ValueError('browser web fetch is not enabled')
                            if browser_fetch_calls>=8:
                                raise ValueError('Web budget exhausted.')
                            browser_fetch_calls+=1
                            value=await fetch_page_with_browser(str(event.get('url') or ''))
                        else:raise ValueError('unknown bridge method')
                        return {'type':'rpc_result','id':event['id'],'result':value,
                                'readPaths':list(paths),'imageReadPaths':list(authorized_image_paths)}
                    except Exception as exc:
                        return {'type':'rpc_result','id':event['id'],
                                'error':str(exc)[:500] if isinstance(exc,ValueError) else type(exc).__name__}
            if dsh_mode=="daemon" and not memory_only:
                # Offline memory maintenance deliberately keeps the one-shot
                # subprocess: it must not append to a live group session and
                # reuses its dedicated import profile.
                return await _run_daemon_turn(
                    scope=scope,text=text,context=context,remember=remember,
                    guard=guard is not None,compact=compact,run_id=run_id,
                    on_event=on_event,on_started=on_started,session_title=session_title,
                    usage_scene=usage_scene,thinking=thinking,vision=vision,
                    provider=effective_provider,model=effective_model,system_prompt=system_prompt,
                    fallback_enabled=bool(fallback_route is not None and not fallback_active),
                    fallback_provider=(fallback_route or {}).get("provider",""),
                    fallback_model=(fallback_route or {}).get("model",""),
                    aux_provider=env.get("CSBOT_AUX_PROVIDER",""),
                    aux_model=env.get("CSBOT_AUX_MODEL",""),
                    image_gen_enabled=image_gen_enabled,workspace=workspace,paths=paths,
                    authorized_image_paths=authorized_image_paths,image_views=image_views,
                    dispatch_rpc=dispatch_rpc,report_usage=report_usage,
                    usage_events=usage_events,
                    fallback_state=fallback_state,breaker=breaker,route_mode=route_mode,
                    route_decision=route_decision,probe_lease=probe_lease,
                    memory_scope_workspace=(str(Path(memory_source_dir).parent/"workspace")
                                            if memory_source_dir is not None and read_only_memory else ""),
                    read_only_memory=read_only_memory,diagnostics=diagnostics,
                    api_key=api_key,effective_api_key=effective_api_key,
                    original_model=model,model_endpoint=endpoint,
                    browser_fetch_enabled=browser_fetch_enabled,
                    image_send_enabled=image_send_enabled,
                    html_render_enabled=html_render_enabled)
            profile=root/("memory-import-profile.json" if memory_only else "profile.json")
            profile.write_text(json.dumps(render_profile(env)))
            async with LIVE_SLOTS:
                # The shared fallback cache is disposable but not self-healing after
                # a Linux→Windows copy (real dirs instead of junctions): repair it
                # under the one-process slot, otherwise dsh-app-boot aborts before
                # `ready` on every single turn.
                try:
                    repaired=repair_profile_cache(root/"harness")
                except OSError as exc:
                    logger.warning("DSH profile cache repair skipped: %s",type(exc).__name__)
                else:
                    if repaired:
                        logger.warning("DSH profile cache was incompatible and has been rebuilt: %s",repaired)
                if not memory_only and artifacts.is_dir():
                    for path in artifacts.iterdir():
                        if path.is_file() and not path.is_symlink(): path.unlink()
                if on_started:await on_started()
                process=await asyncio.create_subprocess_exec(*executable,"--profile","sdk-minimal",
                    "--patch",str(profile),cwd=workspace,env=env,
                    stdin=asyncio.subprocess.PIPE,stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE,
                    limit=2*1024**2,
                    **({"creationflags":getattr(subprocess,"CREATE_NO_WINDOW",0)} if os.name=="nt" else {}))
                # Drain diagnostics without copying user chat or credentials into logs.
                error_tail=bytearray()
                async def drain_errors():
                    while chunk:=await process.stderr.read(8192):
                        error_tail.extend(chunk)
                        del error_tail[:-16000]
                errors=asyncio.create_task(drain_errors())
                result=None
                fallback_event=None
                acks={}
                write_lock=asyncio.Lock()
                async def send(value):
                    async with write_lock:
                        process.stdin.write((json.dumps(value,ensure_ascii=False)+'\n').encode())
                        await process.stdin.drain()
                async def steer(text):
                    import uuid
                    key=uuid.uuid4().hex
                    future=asyncio.get_running_loop().create_future();acks[key]=future
                    try:
                        await send({'type':'steer','id':key,'text':text})
                        return await asyncio.wait_for(asyncio.shield(future),10)
                    except (BrokenPipeError,ConnectionResetError,TimeoutError):
                        raise ValueError('补充的投递状态尚未确认，请查看当前回复；未自动重复提交') from None
                    finally:acks.pop(key,None)
                rpc_tasks=[]
                async def handle_rpc(event):
                    await send(await dispatch_rpc(event))
                try:
                    async with asyncio.timeout(600):
                        while line:=await process.stdout.readline():
                            if not line.startswith(b"CSBOT:"): continue
                            event=json.loads(line[6:])
                            if event["type"]=="ready":
                                request={"type":"start","sessionId":"csbot-"+scope,"text":text,
                                         "context":context,"remember":remember,"readPaths":list(paths),
                                         "imageReadPaths":list(authorized_image_paths),"guard":guard is not None,
                                         "legacyMemory":legacy_memory,"compact":compact,"memoryOnly":memory_only,"memoryCheckTitles":list(memory_check_titles),"memoryActions":list(memory_actions)}
                                await send(request)
                                if run_id:ACTIVE[run_id]=steer
                            elif event['type']=='steer_ack':
                                if future:=acks.get(event['id']):
                                    if not future.done():future.set_result(event['accepted'])
                            elif event['type']=='trace':
                                if on_event:
                                    for item in event['events']:on_event(item)
                            elif event["type"]=="rpc":
                                rpc_tasks.append(asyncio.create_task(handle_rpc(event)))
                            elif event["type"]=="usage":
                                await report_usage(normalize_dsh_usage(event))
                            elif event["type"]=="fallback":
                                # Layer 2 moved this step to deepseek-flash: trip the
                                # shared breaker immediately so the next turn skips
                                # the dead proxy instead of waiting out a timeout.
                                fallback_event=event
                                fallback_state["event"]=event
                                summary=None
                                if breaker is not None:
                                    summary=breaker.record_failure(
                                        code=str(event.get("code") or "UNKNOWN"),
                                        reason=str(event.get("reason") or ""),
                                        lease_id=probe_lease,
                                        secrets=(api_key,effective_api_key,
                                                 env.get("DEEPSEEK_API_KEY",""),
                                                 env.get("CSBOT_SEARCH_API_KEY","")))
                                logger.warning("DSH 轮内已切换纯文本兜底（code=%s, to=%s, tripped=%s）",
                                               str(event.get("code") or "UNKNOWN"),
                                               str(event.get("toModel") or effective_model),
                                               bool(summary and summary.get("tripped")))
                            elif event["type"]=="complete": result=event
                            elif event["type"]=="error":
                                # Configuration/runtime details stay out of the group
                                # chat, but the sanitized cause must reach the log and
                                # diagnostics: `type(exc).__name__` alone cannot be
                                # debugged.
                                detail=_sanitize_daemon_error(event.get("error"),
                                                              secrets=(api_key,effective_api_key),
                                                              endpoints=(endpoint,effective_endpoint))
                                logger.error("DSH execution failed (run_id=%s, scope=%s): %s",
                                             run_id or "-",scope,detail or "unknown error")
                                if diagnostics:
                                    diagnostics({"error":detail or "unknown error","run_id":run_id,
                                                 "session_id":"csbot-"+scope})
                                raise RuntimeError(f"DSH execution failed: {detail}" if detail else "DSH execution failed")
                        await process.wait()
                        if process.returncode or not result:
                            # Without this the turn surfaced as a bare RuntimeError:
                            # the crash text only ever reached `diagnostics`, which the
                            # QQ path does not pass. Keep it sanitized and bounded.
                            # The drain task must also have seen the pipe's EOF before
                            # the crash text can be quoted; the process is gone here.
                            with suppress(Exception):
                                await asyncio.wait_for(errors,5)
                            detail=_SECRET_PATTERN.sub(
                                "[REDACTED]",
                                " ".join(_redact(error_tail.decode(errors="replace")).split())[-800:],
                            ) if error_tail else ""
                            logger.error("DSH process exited without a durable result (run_id=%s, exit=%s): %s",
                                         run_id or "-",process.returncode,detail or "no process output")
                            if diagnostics:
                                diagnostics({"error":detail or "no process output","run_id":run_id,
                                             "session_id":"csbot-"+scope,"exit_code":process.returncode})
                            raise RuntimeError("DSH process exited without a durable result"+
                                               (f": {detail}" if detail else ""))
                        if result.get("reason",{}).get("kind")!="completed":
                            if diagnostics: diagnostics(_redact(result.get("reason", {})))
                            raise RuntimeError("DSH turn did not complete")
                        result["usage"]=usage_events
                        if breaker is not None and route_mode in ("primary","probe") and fallback_event is None:
                            transition=breaker.record_success(lease_id=probe_lease)
                            if transition.get("recovered"):
                                logger.info("OpenAI 半开探测成功，熔断器已恢复 CLOSED")
                        if fallback_active:
                            result["fallback"]={"used":True,"mode":"circuit_open_fallback",
                                                "from_provider":"openai","from_model":model,
                                                "provider":effective_provider,"model":effective_model,
                                                "code":(route_decision or {}).get("reason_code") or "CIRCUIT_OPEN"}
                        elif fallback_event is not None:
                            result["fallback"]={"used":True,"mode":"mid_turn_fallback",
                                                "from_provider":"openai","from_model":model,
                                                "provider":str(fallback_event.get("toProvider") or effective_provider),
                                                "model":str(fallback_event.get("toModel") or effective_model),
                                                "code":str(fallback_event.get("code") or "")}
                        else:
                            result["fallback"]={"used":False,"mode":"primary" if use_openai else "native",
                                                "provider":effective_provider,"model":effective_model}
                        return result
                finally:
                    if run_id:ACTIVE.pop(run_id,None)
                    for future in acks.values():
                        if not future.done():future.set_exception(ValueError('补充未确认，执行进程已退出；未自动重复提交'))
                    for task in rpc_tasks:
                        if not task.done():task.cancel()
                    await asyncio.gather(*rpc_tasks,return_exceptions=True)
                    if process.returncode is None:
                        process.kill()
                        await process.wait()
                    await errors
                    if diagnostics and error_tail:
                        diagnostics(_redact(error_tail.decode(errors="replace")))
                    for view in image_views:
                        view.unlink(missing_ok=True)
    finally:
        # A half-open probe lease must never outlive this turn, whatever
        # fails before the process slot is even taken (profile render,
        # source snapshot, proxy/env validation, sandbox setup, or cancel).
        if probe_lease and breaker is not None:
            breaker.release_probe(probe_lease)

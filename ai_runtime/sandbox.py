"""Run untrusted Python in a disposable Linux container; fail closed if absent."""
import asyncio
import base64
import contextlib
import io
import json
import os
from pathlib import Path
import re
import tarfile
import tempfile
import urllib.parse
import uuid

_PROXY_URL_ENV = "CS_AI_SANDBOX_PROXY_URL"
_PROXY_TOKEN_ENV = "CS_AI_SANDBOX_PROXY_TOKEN"
_PROXY_TOKEN_FILE_ENV = "CS_AI_SANDBOX_PROXY_TOKEN_FILE"
_PROXY_LINE_LIMIT = 64 * 1024 * 1024
_PROXY_TIMEOUT = 90


def _env_value(value, name):
    """Explicit argument wins (empty string disables); otherwise read the environment."""
    if value is not None:
        return str(value).strip()
    return str(os.environ.get(name) or "").strip()


def _read_proxy_token(value=None):
    """Read the remote proxy secret locally; it is never logged or sent anywhere else."""
    if value is not None:
        return str(value).strip()
    token = str(os.environ.get(_PROXY_TOKEN_ENV) or "").strip()
    if token:
        return token
    path = str(os.environ.get(_PROXY_TOKEN_FILE_ENV) or "").strip()
    if not path:
        return ""
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def _parse_proxy_address(url):
    """Validate ``tcp://host:port`` and return ``(host, port)``."""
    parsed = urllib.parse.urlsplit(str(url or "").strip())
    if parsed.scheme != "tcp" or not parsed.hostname:
        raise ValueError("CS_AI_SANDBOX_PROXY_URL must be tcp://host:port")
    try:
        port = parsed.port
    except ValueError:
        port = None
    if not port:
        raise ValueError("CS_AI_SANDBOX_PROXY_URL must be tcp://host:port")
    return parsed.hostname, port


def _proxy_settings(url=None, token=None):
    """Resolve URL/token from arguments or the environment, failing closed if absent."""
    raw_url = _env_value(url, _PROXY_URL_ENV)
    if not raw_url:
        raise ValueError("sandbox proxy URL is not configured")
    host, port = _parse_proxy_address(raw_url)
    secret = _read_proxy_token(token)
    if not secret:
        raise ValueError("sandbox proxy token is required")
    return host, port, secret


def _pack_tree(root):
    """Pack a directory into an in-memory tar.gz; symlinks are skipped, never followed."""
    root = Path(root)
    if not root.is_dir():
        raise ValueError("sandbox source snapshot is unavailable")
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for current, dirnames, filenames in os.walk(root, followlinks=False):
            base = Path(current)
            dirnames[:] = sorted(name for name in dirnames
                                 if not (base / name).is_symlink())
            for name in dirnames:
                path = base / name
                archive.add(path, arcname=path.relative_to(root).as_posix(),
                            recursive=False)
            for name in sorted(filenames):
                path = base / name
                if path.is_symlink() or not path.is_file():
                    continue
                archive.add(path, arcname=path.relative_to(root).as_posix(),
                            recursive=False)
    return buffer.getvalue()


async def _write_message(writer, message):
    writer.write(json.dumps(message, ensure_ascii=False).encode("utf-8") + b"\n")
    await writer.drain()


async def _proxy_request(host, port, message, *, timeout=20):
    """One request/response exchange with the remote proxy."""
    try:
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_connection(host, port, limit=_PROXY_LINE_LIMIT)
            try:
                await _write_message(writer, message)
                line = await reader.readline()
            finally:
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()
    except TimeoutError:
        raise ValueError("sandbox proxy timed out") from None
    except OSError:
        raise ValueError("sandbox proxy connection failed") from None
    if not line:
        raise ValueError("sandbox proxy connection closed")
    try:
        response = json.loads(line)
    except ValueError:
        raise ValueError("invalid sandbox proxy response") from None
    if not isinstance(response, dict):
        raise ValueError("invalid sandbox proxy response")
    if response.get("type") == "error":
        raise ValueError(str(response.get("error") or "sandbox proxy error")[:500])
    if response.get("type") != "ok":
        raise ValueError("invalid sandbox proxy response")
    return response


async def probe_remote_sandbox(url=None, token=None):
    """Ask the remote proxy whether its Docker image exists.

    Returns the ``health`` payload (``image`` and ``image_id``). ``url``/``token``
    default to the same environment variables the sandbox uses.
    """
    host, port, secret = _proxy_settings(url, token)
    return await _proxy_request(host, port, {"op": "health", "token": secret})


async def cleanup_remote_sandboxes(url=None, token=None):
    """Remove abandoned remote sandbox containers; returns the cleaned count."""
    host, port, secret = _proxy_settings(url, token)
    response = await _proxy_request(host, port, {"op": "cleanup", "token": secret})
    try:
        return int(response.get("cleaned", 0))
    except (TypeError, ValueError):
        raise ValueError("invalid sandbox proxy response") from None


class ScriptSandbox:
    def __init__(self, dispatch, artifacts: Path, image="csbot-ai-python:1", *, source_root: Path | None = None,
                 files_root: Path | None = None, proxy_url=None, proxy_token=None):
        self.dispatch,self.artifacts,self.image = dispatch,artifacts,image
        self.source_root = source_root
        self.files_root = files_root
        # Empty/absent proxy URL keeps the original local docker path (fail closed:
        # it never silently downgrades to executing on the host).
        self.proxy_url = _env_value(proxy_url, _PROXY_URL_ENV)
        self._proxy_token_value = None if proxy_token is None else str(proxy_token).strip()

    async def run(self, code: str):
        if not isinstance(code,str) or len(code.encode()) > 64*1024:
            raise ValueError("script must be <=64 KiB")
        if self.proxy_url:
            return await self._run_remote(code)
        return await self._run_local(code)

    async def _run_local(self, code):
        name = "csbot-ai-"+uuid.uuid4().hex
        count = 0
        tasks = set()
        async def serve(reader,writer):
            nonlocal count
            tasks.add(asyncio.current_task())
            try:
                count += 1
                if count > 32:
                    raise ValueError("query budget exhausted (32 calls per script)")
                raw = await asyncio.wait_for(reader.readline(),2)
                if len(raw)>32*1024:
                    raise ValueError("request too large")
                request = json.loads(raw)
                result = await asyncio.wait_for(self.dispatch(request),15)
                reply = {"result":result}
            except Exception as exc:
                # Never return driver exceptions with DSNs, SQL or host paths.
                reply = {"error":str(exc)[:500] if isinstance(exc,ValueError) else type(exc).__name__}
            try:
                encoded=json.dumps(reply,ensure_ascii=False).encode()+b"\n"
                if len(encoded)>512*1024:
                    encoded=b'{"error":"result too large"}\n'
                writer.write(encoded)
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()
                tasks.discard(asyncio.current_task())

        with tempfile.TemporaryDirectory(prefix="csbot-broker-") as directory:
            # Docker mounts only this empty transport directory, never secrets,
            # model credentials, DB files or the Docker socket. Optional /source
            # contains only the disposable Git HEAD snapshot, never the checkout.
            os.chmod(directory,0o755)
            socket_path = Path(directory)/"data.sock"
            server = await asyncio.start_unix_server(serve,str(socket_path),limit=32769)
            os.chmod(socket_path,0o666)
            command = ["docker","run","--rm","-i","--name",name,"--label","csbot.ai.sandbox=true","--network","none",
                       "--read-only","--cap-drop","ALL","--security-opt","no-new-privileges",
                       "--pids-limit","32","--memory","192m","--memory-swap","192m","--cpus","0.5",
                       "--ulimit","fsize=8388608:8388608","--ulimit","nofile=64:64",
                       "--tmpfs","/work:rw,noexec,nosuid,nodev,size=32m,mode=1777",
                       "--tmpfs","/tmp:rw,noexec,nosuid,nodev,size=16m,mode=1777",
                       "--mount",f"type=bind,src={directory},dst=/broker,readonly",
                       ]
            font=Path(__file__).resolve().parents[1]/'assets/merged.ttf'
            if font.is_file():command+=['--mount',f'type=bind,src={font},dst=/opt/chart-font.ttf,readonly']
            if self.source_root is not None:
                command += ["--mount", f"type=bind,src={self.source_root},dst=/source,readonly"]
            if self.files_root is not None:
                # 本轮下载的群文件单独只读挂载，绝不暴露宿主其他目录。
                command += ["--mount", f"type=bind,src={self.files_root},dst=/files,readonly"]
            command.append(self.image)
            process = None
            output=bytearray()
            async def capture():
                while chunk := await process.stdout.read(16384):
                    output.extend(chunk)
                    if len(output)>4*1024**2:
                        raise ValueError("script output exceeded 4 MiB")
            try:
                process = await asyncio.create_subprocess_exec(*command,stdin=asyncio.subprocess.PIPE,
                            stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.STDOUT)
                async with asyncio.timeout(45):
                    process.stdin.write(code.encode())
                    await process.stdin.drain()
                    process.stdin.close()
                    await capture()
                    await process.wait()
                if process.returncode == 125:
                    raise ValueError("isolated script runner unavailable; deployment preflight required")
            finally:
                # Docker CLI termination alone does not terminate the container.
                try:
                    cleanup=await asyncio.create_subprocess_exec("docker","rm","-f",name,
                        stdout=asyncio.subprocess.DEVNULL,stderr=asyncio.subprocess.DEVNULL)
                    await asyncio.wait_for(cleanup.wait(),10)
                finally:
                    if process:
                        # A full pipe pauses asyncio's transport and can keep
                        # wait() pending even after SIGKILL. Drain and discard
                        # remaining output while reaping the terminated CLI.
                        async def discard():
                            while await process.stdout.read(16384): pass
                        remaining=asyncio.create_task(discard())
                        if process.returncode is None: process.kill()
                        await process.wait()
                        await remaining
                    server.close()
                    await server.wait_closed()
                    for task in list(tasks): task.cancel()
                    await asyncio.gather(*list(tasks),return_exceptions=True)
            return self._finalize(process.returncode, output)

    async def _run_remote(self, code):
        """Send the script (and read-only trees) to the remote proxy and relay queries."""
        host, port = _parse_proxy_address(self.proxy_url)
        token = _read_proxy_token(self._proxy_token_value)
        if not token:
            raise ValueError("sandbox proxy token is required")
        request = {"op":"run","token":token,"code":code}
        if self.source_root is not None:
            request["source_tar_b64"] = base64.b64encode(_pack_tree(self.source_root)).decode("ascii")
        if self.files_root is not None:
            request["files_tar_b64"] = base64.b64encode(_pack_tree(self.files_root)).decode("ascii")
        try:
            async with asyncio.timeout(_PROXY_TIMEOUT):
                reader, writer = await asyncio.open_connection(host, port, limit=_PROXY_LINE_LIMIT)
                try:
                    await _write_message(writer, request)
                    return await self._relay_remote(reader, writer)
                finally:
                    writer.close()
                    with contextlib.suppress(Exception):
                        await writer.wait_closed()
        except TimeoutError:
            raise ValueError("sandbox proxy timed out") from None
        except OSError:
            raise ValueError("sandbox proxy connection failed") from None

    async def _relay_remote(self, reader, writer):
        """Answer container queries locally until the proxy returns the final result."""
        while True:
            line = await reader.readline()
            if not line:
                raise ValueError("sandbox proxy connection closed")
            try:
                message = json.loads(line)
            except ValueError:
                raise ValueError("invalid sandbox proxy response") from None
            kind = message.get("type") if isinstance(message, dict) else None
            if kind == "query":
                reply = await self._answer_query(message)
                encoded = json.dumps({"type":"query_result","id":message.get("id"),
                                      "reply":reply},ensure_ascii=False).encode()+b"\n"
                if len(encoded)>512*1024:
                    encoded = json.dumps({"type":"query_result","id":message.get("id"),
                                          "reply":{"error":"result too large"}},
                                         ensure_ascii=False).encode()+b"\n"
                writer.write(encoded)
                await writer.drain()
            elif kind == "result":
                return self._finalize(message.get("exit_code"), message.get("output",""))
            elif kind == "error":
                raise ValueError(str(message.get("error") or "sandbox proxy error")[:500])
            else:
                raise ValueError("invalid sandbox proxy response")

    async def _answer_query(self, message):
        """Same local dispatch and same sanitizer as the Unix-socket transport."""
        try:
            result = await asyncio.wait_for(self.dispatch(message.get("request")),15)
            return {"result":result}
        except Exception as exc:
            # Never return driver exceptions with DSNs, SQL or host paths.
            return {"error":str(exc)[:500] if isinstance(exc,ValueError) else type(exc).__name__}

    def _finalize(self, exit_code, output):
        if not isinstance(output,str):
            output = bytes(output).decode(errors="replace")
        files,lines,deliver=[],[],[]
        self.artifacts.mkdir(parents=True,exist_ok=True)
        for line in output.splitlines():
            if line.startswith("CSBOT_ARTIFACT:"):
                value=json.loads(line.removeprefix("CSBOT_ARTIFACT:"))
                filename=value["name"]
                if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}\.(png|jpe?g|gif|webp|txt|csv|json|html)",
                                    filename, re.IGNORECASE):
                    raise ValueError("invalid artifact name")
                data=base64.b64decode(value["data"],validate=True)
                if len(data)>2*1024**2 or len(files)>=8:
                    raise ValueError("artifact budget exceeded")
                path=self.artifacts/(uuid.uuid4().hex[:8]+"-"+filename)
                path.write_bytes(data)
                files.append(str(path.resolve()))
                if value.get('send'):
                    if path.suffix.lower() not in {'.png','.jpg','.jpeg','.gif','.webp'}:raise ValueError('Only images can be submitted')
                    from PIL import Image, UnidentifiedImageError
                    try:
                        with Image.open(path) as image:
                            if image.format not in {'PNG','JPEG','GIF','WEBP'}:raise ValueError('Only PNG/JPEG/GIF/WebP content can be submitted')
                            if image.width*image.height>16_000_000:raise ValueError('Generated image exceeds pixel budget')
                            image.verify()
                    except (UnidentifiedImageError, Image.DecompressionBombError, OSError, SyntaxError):
                        raise ValueError('invalid image content') from None
                    deliver.append({'path':str(path.resolve()),'caption':str(value.get('caption',''))[:200]})
            else:
                lines.append(line)
        text="\n".join(lines)
        return {"exit_code":exit_code,"output":text[:24000],"truncated":len(text)>24000,"artifacts":files,'deliver_images':deliver}

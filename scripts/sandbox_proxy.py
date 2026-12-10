"""Remote Docker sandbox broker for CSBot (Python 3.11+, standard library only).

Deployed on the Linux host that owns Docker (``cgserver``). The bot host sends
untrusted agent scripts over a small JSON-lines TCP protocol; this process
still creates one throwaway, heavily restricted container per script and
forwards the container's ``csdata`` calls back to the bot host over the same
connection. Database access, authorization and credentials therefore never
leave the bot host.

Protocol (one JSON object per line, UTF-8, ``\\n`` terminated):

* client -> proxy: ``{"op":"health","token":...}`` /
  ``{"op":"cleanup","token":...}`` /
  ``{"op":"run","token":...,"code":...,"source_tar_b64":...,"files_tar_b64":...}``
* proxy -> client during ``run``: ``{"type":"query","id":N,"request":{...}}``
* client -> proxy during ``run``: ``{"type":"query_result","id":N,"reply":{...}}``
* proxy -> client final: ``{"type":"result","exit_code":N,"output":"..."}``
* errors: ``{"type":"error","error":"..."}``

Every side effect (Docker CLI calls and the container Unix-socket channel) is
injectable through :class:`SandboxProxy`, so the full protocol can be tested
offline on Windows without Docker.
"""
import argparse
import asyncio
import base64
import binascii
import contextlib
import hmac
import io
import ipaddress
import json
import os
from pathlib import Path
import posixpath
import sys
import tarfile
import tempfile
import uuid

LABEL = "csbot.ai.sandbox=true"

# Read buffers: a run request can carry two base64 tar.gz archives inside the
# documented limits, so the JSON line limit is deliberately much larger than a
# single query line.
MAX_LINE = 64 * 1024 * 1024
MAX_CODE = 64 * 1024
MAX_QUERIES = 32
MAX_QUERY_BYTES = 32 * 1024
MAX_REPLY_BYTES = 512 * 1024
MAX_OUTPUT = 4 * 1024 * 1024
QUERY_TIMEOUT = 20.0
RUN_TIMEOUT = 45.0
REQUEST_TIMEOUT = 60.0
SOURCE_MAX_BYTES = 24 * 1024 * 1024
SOURCE_MAX_FILES = 2000
FILES_MAX_BYTES = 40 * 1024 * 1024
FILES_MAX_FILES = 64

DEFAULT_ALLOWLIST = (
    "127.0.0.0/8",
    "::1/128",
    "100.64.0.0/10",
    "fd7a:115c:a1e0::/48",
)
TOKEN_ENV = "CS_SANDBOX_PROXY_TOKEN"
TOKEN_FILE_ENV = "CS_SANDBOX_PROXY_TOKEN_FILE"


def parse_allowlist(spec: str | None = None) -> tuple:
    """Return the accepted peer networks.

    ``spec`` may be a comma/whitespace separated CIDR list; it defaults to (and
    is extended on top of) loopback plus the Tailscale ranges. Only the two
    networks from the specification are trusted in production; the extra
    parameter exists so the admission logic can be unit tested.
    """
    networks = []
    for item in DEFAULT_ALLOWLIST + tuple((spec or "").replace(",", " ").split()):
        try:
            networks.append(ipaddress.ip_network(item, strict=False))
        except ValueError:
            continue
    return tuple(networks)


def _coerce_address(value) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Parse an address (or IPv4-mapped IPv6) and unwrap the mapped form."""
    if isinstance(value, (ipaddress.IPv4Address, ipaddress.IPv6Address)):
        address = value
    else:
        text = str(value or "").strip()
        if text.startswith("[") and text.endswith("]"):
            text = text[1:-1]
        try:
            address = ipaddress.ip_address(text)
        except ValueError:
            return None
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return address.ipv4_mapped
    return address


def check_peer_ip(peer, allowlist=None) -> bool:
    """True only for loopback and Tailnet peers; everything else is refused."""
    address = _coerce_address(peer)
    if address is None:
        return False
    networks = parse_allowlist() if allowlist is None else tuple(allowlist)
    return any(address in network for network in networks)


def load_token(env=None) -> str:
    """Read the shared secret from env or a file; never log it.

    Returns an empty string when neither source yields a value, which the
    startup path treats as fail-closed configuration.
    """
    values = os.environ if env is None else env
    token = str(values.get(TOKEN_ENV) or "").strip()
    if token:
        return token
    path = str(values.get(TOKEN_FILE_ENV) or "").strip()
    if not path:
        return ""
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def verify_token(provided, expected) -> bool:
    """Constant-time comparison of the request token against the shared secret."""
    if not isinstance(provided, str) or not expected:
        return False
    return hmac.compare_digest(provided.encode("utf-8"), str(expected).encode("utf-8"))


def _safe_error(exc: BaseException) -> str:
    """Mirror the sandbox's sanitizer: our ValueErrors, otherwise just the type."""
    if isinstance(exc, ValueError):
        return str(exc)[:500]
    return type(exc).__name__


def _archive_member_name(name: str) -> str:
    """Normalize a tar member name and reject anything with traversal."""
    if not name or "\x00" in name:
        raise ValueError("invalid archive member")
    if name.startswith(("/", "\\")) or (len(name) > 1 and name[0].isalpha() and name[1] == ":"):
        raise ValueError("absolute archive path rejected")
    normalized = posixpath.normpath(name)
    if normalized in {".", ".."} or normalized.startswith("../") or normalized.startswith("/"):
        raise ValueError("path traversal rejected")
    return normalized


def safe_extract_tar(data: bytes, destination: Path, *, max_bytes: int, max_files: int) -> int:
    """Extract an in-memory tar.gz after strict validation.

    Only regular files and directories are accepted. Absolute paths, ``..``
    components, symlinks, hard links, device/fifo entries and anything exceeding
    the byte/file budgets raise ``ValueError``. Files are written ``0o444`` and
    directories ``0o755``. Returns the number of regular files extracted.
    """
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    try:
        archive = tarfile.open(fileobj=io.BytesIO(data), mode="r:*")
    except (tarfile.TarError, OSError) as exc:
        raise ValueError("invalid tar archive") from exc
    total = 0
    files = 0
    directories = [destination]
    seen = set()
    try:
        for member in archive:
            name = _archive_member_name(member.name)
            if name in seen:
                raise ValueError("duplicate archive member")
            seen.add(name)
            target = destination / Path(*name.split("/"))
            resolved = target.resolve()
            if destination.resolve() not in resolved.parents:
                raise ValueError("path traversal rejected")
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
                directories.append(target)
                continue
            if member.issym() or member.islnk():
                raise ValueError("archive links are rejected")
            if not member.isfile() or member.type not in (tarfile.REGTYPE, tarfile.AREGTYPE):
                raise ValueError("archive special files are rejected")
            files += 1
            total += member.size
            if member.size > max_bytes or total > max_bytes:
                raise ValueError("archive exceeds decompressed byte limit")
            if files > max_files:
                raise ValueError("archive exceeds file count limit")
            target.parent.mkdir(parents=True, exist_ok=True)
            source = archive.extractfile(member)
            if source is None:
                raise ValueError("invalid archive member")
            with source, open(target, "wb") as handle:
                remaining = member.size
                while remaining > 0:
                    chunk = source.read(min(65536, remaining))
                    if not chunk:
                        raise ValueError("truncated archive member")
                    handle.write(chunk)
                    remaining -= len(chunk)
            os.chmod(target, 0o444)
    finally:
        archive.close()
    for directory in directories:
        with contextlib.suppress(OSError):
            os.chmod(directory, 0o755)
    return files


def build_run_command(name, broker_dir, *, image, font=None, source_dir=None,
                      files_dir=None) -> list:
    """Docker argument vector, byte-for-byte the same restrictions as the local sandbox."""
    command = ["docker", "run", "--rm", "-i", "--name", name, "--label", LABEL,
               "--network", "none", "--read-only", "--cap-drop", "ALL",
               "--security-opt", "no-new-privileges", "--pids-limit", "32",
               "--memory", "192m", "--memory-swap", "192m", "--cpus", "0.5",
               "--ulimit", "fsize=8388608:8388608", "--ulimit", "nofile=64:64",
               "--tmpfs", "/work:rw,noexec,nosuid,nodev,size=32m,mode=1777",
               "--tmpfs", "/tmp:rw,noexec,nosuid,nodev,size=16m,mode=1777",
               "--mount", f"type=bind,src={broker_dir},dst=/broker,readonly",
               ]
    if font is not None:
        command += ["--mount", f"type=bind,src={font},dst=/opt/chart-font.ttf,readonly"]
    if source_dir is not None:
        command += ["--mount", f"type=bind,src={source_dir},dst=/source,readonly"]
    if files_dir is not None:
        command += ["--mount", f"type=bind,src={files_dir},dst=/files,readonly"]
    command.append(image)
    return command


def _decode_archive(value, label: str):
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"invalid {label} archive")
    if len(value) > MAX_LINE:
        raise ValueError(f"{label} archive is too large")
    try:
        return base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValueError(f"invalid {label} archive") from exc


async def _write_line(writer, message) -> None:
    writer.write(json.dumps(message, ensure_ascii=False).encode("utf-8") + b"\n")
    await writer.drain()


class DockerClient:
    """Async wrapper over the Docker CLI; replaceable for offline tests."""

    def __init__(self, executable: str = "docker"):
        self.executable = executable

    async def _exec(self, *args, timeout: float = 10.0) -> tuple:
        process = await asyncio.create_subprocess_exec(
            self.executable, *args,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
        output = bytearray()
        try:
            async with asyncio.timeout(timeout):
                while chunk := await process.stdout.read(16384):
                    output.extend(chunk)
                code = await process.wait()
        finally:
            if process.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
                await process.wait()
        return code, bytes(output)

    async def image_id(self, image: str):
        code, output = await self._exec(
            "image", "inspect", image, "--format", "{{.Id}}")
        if code != 0:
            return None
        return output.decode("utf-8", "replace").strip() or None

    async def list_sandbox_containers(self) -> list:
        code, output = await self._exec(
            "ps", "-aq", "--filter", f"label={LABEL}")
        if code != 0:
            raise RuntimeError("docker ps failed")
        return output.decode("utf-8", "replace").split()

    async def remove_containers(self, ids) -> None:
        if not ids:
            return
        code, _ = await self._exec("rm", "-f", *ids, timeout=20)
        if code != 0:
            raise RuntimeError("docker rm failed")

    async def remove(self, name: str) -> None:
        """Best-effort container removal; the ``finally`` path must never raise."""
        try:
            await self._exec("rm", "-f", name)
        except (OSError, asyncio.TimeoutError):
            pass

    async def spawn(self, command, stdin: bytes, *, socket_path, workdir) -> tuple:
        """Start the container and collect its combined output (<=4 MiB)."""
        process = await asyncio.create_subprocess_exec(
            *command, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
        output = bytearray()

        async def capture():
            while chunk := await process.stdout.read(16384):
                output.extend(chunk)
                if len(output) > MAX_OUTPUT:
                    raise ValueError("script output exceeded 4 MiB")

        capture_task = asyncio.create_task(capture())
        wait_task = asyncio.create_task(process.wait())
        try:
            if process.stdin is not None:
                process.stdin.write(stdin)
                await process.stdin.drain()
                process.stdin.close()
            await asyncio.wait({capture_task, wait_task},
                               return_when=asyncio.FIRST_EXCEPTION)
            if capture_task.done() and capture_task.exception() is not None:
                raise capture_task.exception()
            await wait_task
            if not capture_task.done():
                await capture_task
            return process.returncode, bytes(output)
        finally:
            if process.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
            await asyncio.gather(capture_task, wait_task, return_exceptions=True)


class UnixBroker:
    """Serve ``/broker/data.sock`` for the container and relay to the client.

    ``handler`` is an async callable that maps one parsed container request to
    one reply dict. The broker owns the per-run query counter upstream.
    """

    def __init__(self, directory, handler, *, timeout: float = QUERY_TIMEOUT):
        self.directory = Path(directory)
        self.handler = handler
        self.socket_path = self.directory / "data.sock"
        self.timeout = timeout
        self._server = None
        self._tasks = set()

    async def __aenter__(self):
        self._server = await asyncio.start_unix_server(
            self._accept, str(self.socket_path), limit=MAX_QUERY_BYTES + 1)
        os.chmod(self.socket_path, 0o666)
        return self

    async def __aexit__(self, *exc_info):
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    async def _accept(self, reader, writer):
        task = asyncio.current_task()
        self._tasks.add(task)
        try:
            await self._serve(reader, writer)
        finally:
            self._tasks.discard(task)

    async def _serve(self, reader, writer):
        reply = None
        try:
            try:
                raw = await asyncio.wait_for(reader.readline(), self.timeout)
            except ValueError:
                raw = b""
                reply = {"error": "request too large"}
            if reply is None and len(raw) > MAX_QUERY_BYTES:
                reply = {"error": "request too large"}
            elif reply is None and not raw:
                reply = {"error": "empty request"}
            elif reply is None:
                try:
                    payload = json.loads(raw)
                except ValueError:
                    reply = {"error": "invalid query request"}
                else:
                    reply = await self.handler(payload)
        except Exception as exc:  # noqa: BLE001 - replies are always sanitized
            reply = {"error": _safe_error(exc)}
        finally:
            if not isinstance(reply, dict):
                reply = {"error": "invalid query reply"}
            try:
                encoded = json.dumps(reply, ensure_ascii=False).encode("utf-8") + b"\n"
                if len(encoded) > MAX_REPLY_BYTES:
                    encoded = b'{"error":"result too large"}\n'
                writer.write(encoded)
                await writer.drain()
            except (ConnectionError, OSError):
                pass
            finally:
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()


class ClientBridge:
    """Multiplex container queries over the already-open client connection."""

    def __init__(self, reader, writer, *, timeout: float = QUERY_TIMEOUT):
        self.reader, self.writer = reader, writer
        self.timeout = timeout
        self._pending = {}
        self._next_id = 0
        self._write_lock = asyncio.Lock()
        self._disconnected = False
        self._pump_task = None

    async def __aenter__(self):
        self._pump_task = asyncio.create_task(self._pump())
        return self

    async def __aexit__(self, *exc_info):
        await self.close()

    async def _pump(self):
        try:
            while True:
                line = await self.reader.readline()
                if not line:
                    break
                try:
                    message = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(message, dict) or message.get("type") != "query_result":
                    continue
                future = self._pending.get(message.get("id"))
                if future is None or future.done():
                    continue
                reply = message.get("reply")
                future.set_result(reply if isinstance(reply, dict)
                                  else {"error": "invalid query reply"})
        except (ConnectionError, OSError):
            pass
        finally:
            self._disconnected = True
            for future in list(self._pending.values()):
                if not future.done():
                    future.set_exception(ConnectionError("sandbox client disconnected"))

    async def query(self, request) -> dict:
        """Send one ``query`` frame and await the matching ``query_result``."""
        if self._disconnected:
            raise ConnectionError("sandbox client disconnected")
        self._next_id += 1
        query_id = self._next_id
        future = asyncio.get_running_loop().create_future()
        self._pending[query_id] = future
        try:
            async with self._write_lock:
                await _write_line(self.writer,
                                  {"type": "query", "id": query_id, "request": request})
            return await asyncio.wait_for(future, self.timeout)
        except TimeoutError:
            raise ValueError("sandbox query timed out") from None
        finally:
            self._pending.pop(query_id, None)

    async def close(self):
        if self._pump_task is not None:
            self._pump_task.cancel()
            await asyncio.gather(self._pump_task, return_exceptions=True)
            self._pump_task = None


class SandboxProxy:
    """The remote broker: admission, protocol dispatch and container lifecycle."""

    def __init__(self, *, token: str, image: str = "csbot-ai-python:1", font=None,
                 max_concurrency: int = 2, docker=None, broker_factory=None,
                 query_timeout: float = QUERY_TIMEOUT, run_timeout: float = RUN_TIMEOUT):
        if not token:
            raise ValueError("sandbox proxy token is required")
        self.token = token
        self.image = image
        self.font = Path(font) if font is not None else None
        self.max_concurrency = max(1, int(max_concurrency))
        self.query_timeout = query_timeout
        self.run_timeout = run_timeout
        self.docker = docker if docker is not None else DockerClient()
        self.broker_factory = broker_factory if broker_factory is not None else UnixBroker
        self._semaphore = asyncio.Semaphore(self.max_concurrency)

    # -- request handling -------------------------------------------------
    async def handle_request(self, request, query=None) -> dict:
        """Validate one parsed request and return the response frame."""
        if not isinstance(request, dict):
            return {"type": "error", "error": "invalid request"}
        if not verify_token(request.get("token"), self.token):
            return {"type": "error", "error": "unauthorized"}
        op = request.get("op")
        try:
            if op == "health":
                image_id = await self.docker.image_id(self.image)
                if not image_id:
                    return {"type": "error", "error": "sandbox image unavailable"}
                return {"type": "ok", "image": self.image, "image_id": image_id}
            if op == "cleanup":
                ids = await self.docker.list_sandbox_containers()
                if ids:
                    await self.docker.remove_containers(list(ids))
                return {"type": "ok", "cleaned": len(ids)}
            if op == "run":
                if query is None:
                    return {"type": "error", "error": "run requires a client connection"}
                return await self._run(request, query)
            return {"type": "error", "error": "unknown operation"}
        except Exception as exc:  # noqa: BLE001 - responses are sanitized
            return {"type": "error", "error": _safe_error(exc)}

    async def _run(self, request, query) -> dict:
        code = request.get("code")
        if not isinstance(code, str) or len(code.encode("utf-8")) > MAX_CODE:
            raise ValueError("script must be <=64 KiB")
        async with self._semaphore:
            # Decode only after the concurrency slot is held so a burst cannot
            # hold several base64 archives in memory at once.
            source = _decode_archive(request.get("source_tar_b64"), "source")
            files = _decode_archive(request.get("files_tar_b64"), "files")
            with tempfile.TemporaryDirectory(prefix="csbot-sandbox-proxy-") as tmp:
                work = Path(tmp)
                os.chmod(work, 0o755)
                broker = work / "broker"
                broker.mkdir()
                os.chmod(broker, 0o755)
                source_dir = files_dir = None
                if source is not None:
                    source_dir = work / "source"
                    safe_extract_tar(source, source_dir,
                                     max_bytes=SOURCE_MAX_BYTES,
                                     max_files=SOURCE_MAX_FILES)
                if files is not None:
                    files_dir = work / "files"
                    safe_extract_tar(files, files_dir,
                                     max_bytes=FILES_MAX_BYTES,
                                     max_files=FILES_MAX_FILES)
                name = "csbot-ai-" + uuid.uuid4().hex
                count = 0

                async def container_request(payload):
                    nonlocal count
                    count += 1
                    if count > MAX_QUERIES:
                        raise ValueError("query budget exhausted (32 calls per script)")
                    return await query(payload)

                command = build_run_command(
                    name, broker, image=self.image, font=self.font,
                    source_dir=source_dir, files_dir=files_dir)
                try:
                    try:
                        async with self.broker_factory(broker, container_request) as channel:
                            async with asyncio.timeout(self.run_timeout):
                                exit_code, output = await self.docker.spawn(
                                    command, code.encode("utf-8"),
                                    socket_path=channel.socket_path, workdir=work)
                    except TimeoutError:
                        return {"type": "error", "error": "sandbox run timed out"}
                    return {"type": "result", "exit_code": int(exit_code),
                            "output": bytes(output).decode("utf-8", "replace")}
                finally:
                    # Docker CLI termination alone does not terminate the
                    # container; the container name is therefore always removed.
                    await self.docker.remove(name)

    # -- connection handling ---------------------------------------------
    async def handle_client(self, reader, writer) -> None:
        """One TCP client: admission, one request, optional query relay."""
        try:
            peer = writer.get_extra_info("peername")
            host = peer[0] if isinstance(peer, (tuple, list)) and peer else peer
            if not check_peer_ip(host):
                return
            try:
                line = await asyncio.wait_for(reader.readline(), REQUEST_TIMEOUT)
            except TimeoutError:
                return
            except ValueError:
                await _write_line(writer, {"type": "error", "error": "request too large"})
                return
            if not line:
                return
            if len(line) > MAX_LINE:
                await _write_line(writer, {"type": "error", "error": "request too large"})
                return
            try:
                request = json.loads(line)
            except ValueError:
                await _write_line(writer, {"type": "error", "error": "invalid request"})
                return
            if not isinstance(request, dict):
                await _write_line(writer, {"type": "error", "error": "invalid request"})
                return
            if request.get("op") == "run":
                async with ClientBridge(reader, writer, timeout=self.query_timeout) as bridge:
                    response = await self.handle_request(request, bridge.query)
            else:
                response = await self.handle_request(request)
            await _write_line(writer, response)
        except (ConnectionError, OSError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    async def serve(self, host: str = "127.0.0.1", port: int = 18012) -> None:
        """Serve the JSON-lines protocol until cancelled."""
        server = await asyncio.start_server(
            self.handle_client, host, port, limit=MAX_LINE + 1024, reuse_address=True)
        addresses = ", ".join(str(sock.getsockname()) for sock in server.sockets or [])
        print(f"sandbox proxy listening on {addresses}", flush=True)
        async with server:
            await server.serve_forever()


def _resolve_font(value):
    if value is not None:
        path = Path(value)
        if not path.is_file():
            raise ValueError("configured sandbox font is missing")
        return path
    candidate = Path(__file__).resolve().parents[1] / "assets" / "merged.ttf"
    return candidate if candidate.is_file() else None


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18012)
    parser.add_argument("--image", default="csbot-ai-python:1")
    parser.add_argument("--font", type=Path, default=None,
                        help="optional CJK font mounted at /opt/chart-font.ttf")
    parser.add_argument("--max-concurrency", type=int, default=2)
    args = parser.parse_args(argv)
    try:
        token = load_token()
        if not token:
            raise ValueError("sandbox proxy token is required")
        proxy = SandboxProxy(token=token, image=args.image, font=_resolve_font(args.font),
                             max_concurrency=args.max_concurrency)
        asyncio.run(proxy.serve(args.host, args.port))
    except (ValueError, OSError) as exc:
        print(f"sandbox proxy: {exc}", file=sys.stderr)
        raise SystemExit(2) from None
    return 0


if __name__ == "__main__":
    main()

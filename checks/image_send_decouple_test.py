#!/usr/bin/env python3
"""Offline checks for the decoupled AI image pipeline (get/generate vs send).

Everything here is local: no database, no network, no QQ message and no DSH
process. ``run_dsh`` is driven with a stubbed daemon turn that hands back its
real ``dispatch_rpc`` closure, so the RPC budgets and guards are exercised
exactly as the shipped code builds them.
"""
from __future__ import annotations

import asyncio
import base64
from contextlib import ExitStack, nullcontext
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import types
import unittest
from types import SimpleNamespace
from unittest.mock import patch

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

try:  # POSIX-only dependency of the operational store; Windows stubs it.
    import fcntl  # noqa: F401
except ModuleNotFoundError:  # pragma: no cover - Windows local checks only
    sys.modules["fcntl"] = types.SimpleNamespace(
        flock=lambda *args, **kwargs: None, LOCK_EX=2, LOCK_NB=4
    )

from PIL import Image

from ai_runtime import openai_support
import ai_runtime.group_media as group_media
from ai_runtime.group_media import GroupMedia
from ai_runtime.image_send import (
    MAX_SEND_IMAGES_PER_TURN,
    MAX_SEND_IMAGE_BYTES,
    MAX_SEND_IMAGE_PIXELS,
    MAX_SEND_TURN_BYTES,
    SUPPORTED_SEND_IMAGE_FORMATS,
    prepare_send_images,
)
from ai_runtime.media import MediaCache
from ai_runtime.openai_support import generate_openai_image
import ai_runtime.runner as runner
import ai_runtime.service as service


# ---------------------------------------------------------------- image fixture

def png_bytes(color=(10, 20, 30), size=(8, 8)) -> bytes:
    buffer = BytesIO()
    Image.new("RGB", size, color).save(buffer, format="PNG")
    return buffer.getvalue()


def jpeg_bytes(color=(40, 50, 60), size=(12, 9)) -> bytes:
    buffer = BytesIO()
    Image.new("RGB", size, color).save(buffer, format="JPEG")
    return buffer.getvalue()


def webp_bytes(color=(70, 80, 90), size=(11, 7)) -> bytes:
    buffer = BytesIO()
    Image.new("RGB", size, color).save(buffer, format="WEBP")
    return buffer.getvalue()


def gif_bytes(size=(10, 10)) -> bytes:
    frames = [Image.new("RGB", size, (200, 0, 0)), Image.new("RGB", size, (0, 0, 200))]
    buffer = BytesIO()
    frames[0].save(buffer, format="GIF", save_all=True, append_images=frames[1:])
    return buffer.getvalue()


def write_image(directory: Path, name: str, content: bytes) -> Path:
    path = Path(directory) / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


# ------------------------------------------------------- prepare_send_images

class PrepareSendImagesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def prepare(self, items, allowed, **kwargs):
        return prepare_send_images(items, allowed_image_paths=allowed, **kwargs)

    def test_supported_formats_pass_through_original_bytes(self):
        files = {
            "PNG": write_image(self.root, "a.png", png_bytes()),
            "JPEG": write_image(self.root, "b.jpg", jpeg_bytes()),
            "WEBP": write_image(self.root, "c.webp", webp_bytes()),
            "GIF": write_image(self.root, "d.gif", gif_bytes()),
        }
        allowed = set(files.values())
        prepared = self.prepare(
            [{"path": str(path), "caption": f" {name} 图 "} for name, path in files.items()],
            allowed,
        )
        self.assertEqual([item["format"] for item in prepared],
                         ["PNG", "JPEG", "WEBP", "GIF"])
        self.assertEqual([item["caption"] for item in prepared],
                         ["PNG 图", "JPEG 图", "WEBP 图", "GIF 图"])
        for item, (name, path) in zip(prepared, files.items()):
            raw = path.read_bytes()
            self.assertEqual(item["bytes"], len(raw))
            self.assertEqual(Path(item["path"]), path.resolve())
            self.assertGreater(item["width"], 0)
            self.assertGreater(item["height"], 0)
        # Original bytes are untouched: an animated GIF keeps every frame.
        gif_item = prepared[-1]
        with Image.open(gif_item["path"]) as animation:
            self.assertGreater(animation.n_frames, 1)
        self.assertEqual(Path(gif_item["path"]).read_bytes(), files["GIF"].read_bytes())

    def test_caption_is_stripped_and_truncated_to_120_chars(self):
        path = write_image(self.root, "a.png", png_bytes())
        prepared = self.prepare([{"path": str(path), "caption": "长" * 400}], {path})
        self.assertEqual(len(prepared[0]["caption"]), 120)

    def test_urls_are_rejected_with_local_path_guidance(self):
        for value in ("https://example.com/a.png", "HTTP://example.com/a.png"):
            with self.subTest(value=value), self.assertRaises(ValueError) as caught:
                self.prepare([{"path": value}], set())
            message = str(caught.exception)
            self.assertIn("csdata.image", message)
            self.assertIn("member_avatar", message)

    def test_unauthorized_paths_and_symlinks_are_rejected(self):
        allowed = write_image(self.root, "ok.png", png_bytes())
        other = write_image(self.root, "other.png", png_bytes((1, 2, 3)))
        with self.assertRaisesRegex(ValueError, "outside the authorized"):
            self.prepare([{"path": str(other)}], {allowed})
        link = self.root / "link.png"
        try:
            link.symlink_to(allowed)
            created = True
        except (OSError, NotImplementedError):
            created = False
        if created:
            with self.assertRaisesRegex(ValueError, "symlink"):
                self.prepare([{"path": str(link)}], {allowed, link})
        else:  # Windows without symlink rights: force the same fail-closed branch.
            with patch.object(Path, "is_symlink", return_value=True):
                with self.assertRaisesRegex(ValueError, "symlink"):
                    self.prepare([{"path": str(allowed)}], {allowed})

    def test_invalid_items_are_rejected_before_reading_files(self):
        path = write_image(self.root, "a.png", png_bytes())
        cases = (
            ("not-a-list", "must be a list"),
            ([], "每轮最多发送 10 张图片"),
            (["not-a-dict"], "must be an object"),
            ([{"caption": "no path"}], "needs a non-empty local path"),
            ([{"path": ""}], "needs a non-empty local path"),
            ([{"path": "a\x00b.png"}], "needs a non-empty local path"),
        )
        for items, expected in cases:
            with self.subTest(items=items), self.assertRaises(ValueError) as caught:
                self.prepare(items, {path})
            self.assertIn(expected, str(caught.exception))

    def test_non_image_and_corrupt_bytes_are_rejected(self):
        text = self.root / "notes.png"
        text.write_text("plain text, not an image", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unsupported send image format"):
            self.prepare([{"path": str(text)}], {text})
        empty = self.root / "empty.png"
        empty.write_bytes(b"")
        with self.assertRaises(ValueError) as caught:
            self.prepare([{"path": str(empty)}], {empty})
        self.assertIn("empty", str(caught.exception))

    def test_single_image_over_16_mib_is_rejected(self):
        oversized = self.root / "big.png"
        oversized.write_bytes(png_bytes() + b"\x00" * (MAX_SEND_IMAGE_BYTES + 1))
        with self.assertRaisesRegex(ValueError, "16 MiB"):
            self.prepare([{"path": str(oversized)}], {oversized})

    def test_cumulative_turn_bytes_are_enforced(self):
        path = write_image(self.root, "a.png", png_bytes() + b"\x00" * (2 * 1024**2))
        with self.assertRaisesRegex(ValueError, "40 MiB"):
            self.prepare([{"path": str(path)}], {path},
                         already_sent_bytes=MAX_SEND_TURN_BYTES - 1024)

    def test_per_turn_count_budget_is_enforced(self):
        files = [write_image(self.root, f"{index}.png", png_bytes()) for index in range(11)]
        with self.assertRaisesRegex(ValueError, "每轮最多发送 10 张图片"):
            self.prepare([{"path": str(path)} for path in files], set(files))
        with self.assertRaisesRegex(ValueError, "每轮最多发送 10 张图片"):
            self.prepare([{"path": str(files[0])}], {files[0]},
                         already_sent_count=MAX_SEND_IMAGES_PER_TURN)

    def test_constants_match_the_documented_contract(self):
        self.assertEqual(MAX_SEND_IMAGES_PER_TURN, 10)
        self.assertEqual(MAX_SEND_IMAGE_BYTES, 16 * 1024 * 1024)
        self.assertEqual(MAX_SEND_TURN_BYTES, 40 * 1024 * 1024)
        self.assertEqual(MAX_SEND_IMAGE_PIXELS, 64_000_000)
        self.assertEqual(SUPPORTED_SEND_IMAGE_FORMATS,
                         frozenset({"PNG", "JPEG", "WEBP", "GIF"}))

    def test_oversized_pixels_are_rejected(self):
        path = write_image(self.root, "a.png", png_bytes())
        with self.assertRaisesRegex(ValueError, "too large to decode"):
            with patch("ai_runtime.image_send.MAX_SEND_IMAGE_PIXELS", 1):
                self.prepare([{"path": str(path)}], {path})


# ------------------------------------------------- generated images stay local

class _FakeImageResponse:
    status_code = 200

    def json(self):
        return {
            "data": [{"b64_json": base64.b64encode(png_bytes()).decode("ascii")}],
            "usage": None,
        }


class _FakeImageClient:
    def __init__(self, **kwargs):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def post(self, *args, **kwargs):
        return _FakeImageResponse()


class GenerateOpenAIImageDeliveredTest(unittest.TestCase):
    def test_generate_marks_delivered_false_and_writes_a_local_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(openai_support.httpx, "AsyncClient", _FakeImageClient):
                result = asyncio.run(generate_openai_image(
                    prompt="a tiny test image",
                    api_key="sk-fixture-not-a-secret",
                    endpoint="https://api.openai.com/v1",
                    artifacts_dir=Path(tmp),
                ))
            self.assertFalse(result["delivered"])
            self.assertTrue(result["ok"])
            path = Path(result["file_path"])
            self.assertTrue(path.is_file())
            with Image.open(path) as image:
                self.assertEqual(image.format, "PNG")


# ---------------------------------------------------------- runner dispatch

class _SandboxStub:
    artifact_path: Path | None = None
    deliver_images: list = []

    def __init__(self, gateway, artifacts, source_root=None, files_root=None):
        self.gateway = gateway
        self.artifacts = Path(artifacts)
        self.artifacts.mkdir(parents=True, exist_ok=True)

    async def run(self, code):
        artifacts = []
        if type(self).artifact_path is not None:
            type(self).artifact_path.parent.mkdir(parents=True, exist_ok=True)
            type(self).artifact_path.write_bytes(png_bytes())
            artifacts.append(str(type(self).artifact_path))
        return {
            "exit_code": 0,
            "stdout": "",
            "artifacts": artifacts,
            "deliver_images": list(type(self).deliver_images),
        }


class _OpenBreaker:
    def acquire(self):
        return {"mode": "fallback", "reason_code": "SERVER",
                "remaining_cooldown_seconds": 10.0, "lease_id": None}

    def release_probe(self, lease):
        return None


class _RecordingImages:
    """Stands in for service.images(): records captions and returns persisted paths."""

    def __init__(self, archive_dir: Path | None = None):
        self.calls = []
        self.archive_dir = Path(archive_dir) if archive_dir else None

    async def __call__(self, values):
        self.calls.append([dict(item) for item in values])
        persisted = []
        for index, item in enumerate(values):
            if self.archive_dir is None:
                persisted.append(item["path"])
                continue
            path = write_image(self.archive_dir, f"archived-{index}.png", png_bytes())
            persisted.append(str(path))
        return persisted


class RunnerRpcTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.runtime = self.root / "runtime"
        binary = self.runtime / "dsh" / "node_modules" / ".bin" / "dsh"
        binary.parent.mkdir(parents=True, exist_ok=True)
        binary.write_text("", encoding="utf-8")
        (self.runtime / "DATA.md").write_text("data", encoding="utf-8")
        self.state_root = self.root / "state"
        self.workspace = self.state_root / "scopes" / "rpc-check" / "workspace"
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.artifacts = self.workspace / "artifacts"
        self.artifacts.mkdir(parents=True, exist_ok=True)
        _SandboxStub.artifact_path = None
        _SandboxStub.deliver_images = []

    def make_images(self, count: int) -> list[Path]:
        return [write_image(self.workspace, f"src-{index}.png", png_bytes())
                for index in range(count)]

    async def drive(self, *, on_images, read_paths=(), endpoint=None, enable_image_gen=None,
                    enable_image_send=None, fallback=False, dispatch=None, vision=False):
        captured: dict = {}
        others: list = []

        async def fake_daemon(**kwargs):
            captured.update(kwargs)
            return {"messages": [], "tools": [], "reason": {"kind": "completed"}}

        async def fake_dispatch(request):
            return {}

        patches = [
            patch.object(runner, "RUNTIME", self.runtime),
            patch.object(runner, "resolve_dsh_mode", return_value="daemon"),
            patch.object(runner, "_run_daemon_turn", side_effect=fake_daemon),
            patch.object(runner, "source_snapshot",
                         lambda: nullcontext(SimpleNamespace(root=None, guide="", files=()))),
            patch("ai_runtime.sandbox.ScriptSandbox", _SandboxStub),
        ]
        if fallback:
            patches.append(patch.object(runner, "resolve_openai_fallback", return_value={
                "provider": "deepseek-official",
                "base_url": "https://api.deepseek.com/v1",
                "api_key": "sk-fixture",
                "model": "deepseek-flash",
                "context_window": 65536,
            }))
        else:
            patches.append(patch.object(runner, "resolve_openai_fallback", return_value=None))
        with ExitStack() as stack:
            for item in patches:
                stack.enter_context(item)
            await runner.run_dsh(
                scope="rpc-check", text="hi", context="", model="gpt-6.2-sol",
                endpoint=endpoint or "https://api.openai.com/v1",
                api_key="sk-fixture", dispatch=fake_dispatch, read_paths=read_paths,
                remember=False, state_root=self.state_root, on_images=on_images,
                vision=vision, enable_image_gen=enable_image_gen, enable_image_send=enable_image_send,
                circuit_breaker=_OpenBreaker() if fallback else None,
            )
            result = None
            if dispatch is not None:
                result = await captured["dispatch_rpc"](dispatch)
        return captured, result

    async def test_execute_python_exports_but_never_delivers(self):
        images = _RecordingImages()
        _SandboxStub.artifact_path = self.artifacts / "chart.png"
        _SandboxStub.deliver_images = [{"path": str(self.artifacts / "chart.png"),
                                       "caption": "每月胜率"}]
        captured, result = await self.drive(
            on_images=images,
            dispatch={"id": "rpc-1", "method": "execute_python",
                      "code": "csdata.artifact('chart.png', send=True)"},
        )
        self.assertEqual(images.calls, [])
        value = result["result"]
        self.assertIn("send_image", value["note"])
        self.assertIn("仅导出", value["note"])
        self.assertIn(str((self.artifacts / "chart.png").resolve()),
                      result["imageReadPaths"])

    async def test_generate_image_never_delivers_and_budgets_are_independent(self):
        images = _RecordingImages()
        generated: list[Path] = []

        async def fake_generate(**kwargs):
            path = write_image(self.artifacts, f"gen-{len(generated)}.png", png_bytes())
            generated.append(path)
            return {"ok": True, "delivered": False, "file_path": str(path),
                    "caption": "", "usage": {"provider": "openai"}}

        captured: dict = {}
        others: list = []

        async def fake_daemon(**kwargs):
            captured.update(kwargs)
            return {"messages": [], "tools": [], "reason": {"kind": "completed"}}

        async def fake_dispatch(request):
            return {}

        sources = self.make_images(9)

        async def generate_call():
            return await captured["dispatch_rpc"](
                {"id": f"gen-{len(generated)}", "method": "generate_image",
                 "prompt": "画一张图"})

        async def send_call(items):
            return await captured["dispatch_rpc"](
                {"id": "send", "method": "send_image", "images": items})

        with (
            patch.object(runner, "RUNTIME", self.runtime),
            patch.object(runner, "resolve_dsh_mode", return_value="daemon"),
            patch.object(runner, "_run_daemon_turn", side_effect=fake_daemon),
            patch.object(runner, "render_profile", return_value=[]),
            patch.object(runner, "source_snapshot",
                         lambda: nullcontext(SimpleNamespace(root=None, guide="", files=()))),
            patch.object(runner, "generate_openai_image", side_effect=fake_generate),
            patch.object(runner, "resolve_openai_fallback", return_value=None),
            patch("ai_runtime.sandbox.ScriptSandbox", _SandboxStub),
        ):
            await runner.run_dsh(
                scope="rpc-check", text="hi", context="", model="gpt-6.2-sol",
                endpoint="https://api.openai.com/v1", api_key="sk-fixture",
                dispatch=fake_dispatch, read_paths=sources, remember=False,
                state_root=self.state_root, on_images=images,
                enable_image_gen=True,
            )
            first = await generate_call()
            self.assertFalse(first["result"]["delivered"])
            self.assertEqual(images.calls, [])
            self.assertIn(str(generated[0].resolve()), first["imageReadPaths"])
            # The generated file is immediately sendable.
            sent_generated = await send_call([{"path": str(generated[0])}])
            self.assertTrue(sent_generated["result"]["ok"])
            # Generation budget: four per turn, independent of the send budget.
            for _ in range(3):
                self.assertTrue((await generate_call())["result"]["ok"])
            fifth = await generate_call()
            self.assertEqual(fifth["error"], "每轮最多生成 4 张图片")
            # Send budget: 10 per turn across all calls.
            remaining = await send_call([{"path": str(path)} for path in sources])
            self.assertEqual(remaining["result"]["count"], 9)
            self.assertEqual(remaining["result"]["remaining_budget"], 0)
            overflow = await send_call([{"path": str(sources[0])}])
            self.assertEqual(overflow["error"], "每轮最多发送 10 张图片")

    async def test_send_image_delivers_captions_and_reauthorizes_persisted_paths(self):
        sources = self.make_images(2)
        archive = self.root / "archive"
        images = _RecordingImages(archive)
        captured, result = await self.drive(
            on_images=images,
            read_paths=sources,
            dispatch={"id": "send-1", "method": "send_image", "images": [
                {"path": str(sources[0]), "caption": "第一张"},
                {"path": str(sources[1]), "caption": "长" * 200},
            ]},
        )
        value = result["result"]
        self.assertTrue(value["ok"])
        self.assertEqual(value["count"], 2)
        self.assertEqual(value["remaining_budget"], 8)
        self.assertEqual([item["caption"] for item in value["sent"]],
                         ["第一张", "长" * 120])
        self.assertEqual([item["format"] for item in value["sent"]], ["PNG", "PNG"])
        self.assertEqual(images.calls[0][0]["caption"], "第一张")
        persisted = [item["file_path"] for item in value["sent"]]
        for path in persisted:
            self.assertTrue(Path(path).is_file())
            self.assertIn(str(Path(path).resolve()), result["imageReadPaths"])

    async def test_send_image_rejects_urls_and_unauthorized_paths(self):
        sources = self.make_images(1)
        other = write_image(self.root, "outside.png", png_bytes())
        images = _RecordingImages()
        captured, _ = await self.drive(on_images=images, read_paths=sources)
        url_result = await captured["dispatch_rpc"](
            {"id": "u", "method": "send_image",
             "images": [{"path": "https://example.com/a.png"}]})
        self.assertIn("not URLs", url_result["error"])
        outside = await captured["dispatch_rpc"](
            {"id": "o", "method": "send_image", "images": [{"path": str(other)}]})
        self.assertIn("outside the authorized", outside["error"])
        self.assertEqual(images.calls, [])

    async def test_send_image_requires_the_capability_flag(self):
        sources = self.make_images(1)
        images = _RecordingImages()
        captured, result = await self.drive(
            on_images=images, read_paths=sources, enable_image_send=False,
            dispatch={"id": "s", "method": "send_image",
                      "images": [{"path": str(sources[0])}]})
        self.assertEqual(result["error"], "image sending is not enabled")
        self.assertFalse(captured["image_send_enabled"])
        self.assertEqual(images.calls, [])

    async def test_send_image_survives_the_deepseek_flash_fallback(self):
        sources = self.make_images(1)
        images = _RecordingImages()
        captured, result = await self.drive(
            on_images=images, read_paths=sources, fallback=True, vision=True,
            dispatch={"id": "f", "method": "send_image",
                      "images": [{"path": str(sources[0]), "caption": "脚本图"}]})
        self.assertTrue(result["result"]["ok"])
        self.assertEqual(result["result"]["count"], 1)
        self.assertTrue(captured["image_send_enabled"])
        self.assertFalse(captured["image_gen_enabled"])
        self.assertTrue(captured["vision"])
        self.assertIn("当前已临时降级到国内直连的多模态模型", captured["system_prompt"])
        self.assertIn("仍支持看图（read_image）", captured["system_prompt"])
        self.assertIn("仅禁用 OpenAI 生图/改图（generate_image）", captured["system_prompt"])
        self.assertNotIn("read_image 与", captured["system_prompt"])
        self.assertNotIn("或 read_image", captured["system_prompt"])


# --------------------------------------------------- forward GIF frame keeping

class _GifHost:
    gid = "123"

    def __init__(self, tmp: Path):
        self.files_dir = Path(tmp)
        self.cache = MediaCache(Path(tmp) / "cache")
        self.pin_image = None

    async def bot(self):  # pragma: no cover - never used by these checks
        return None

    def close(self):
        self.cache.db.close()


class StorePrivateImageTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(self.tmp.cleanup)
        self.host = _GifHost(Path(self.tmp.name))
        self.addCleanup(self.host.close)
        self.media = GroupMedia(self.host)

    def test_animated_gif_keeps_original_bytes_and_all_frames(self):
        raw = gif_bytes()
        info = self.media._store_private_image(raw)
        stored = Path(info["full_path"]).read_bytes()
        self.assertEqual(stored, raw)
        with Image.open(BytesIO(stored)) as animation:
            self.assertEqual(animation.format, "GIF")
            self.assertGreater(animation.n_frames, 1)

    def test_static_images_are_still_normalized_to_png(self):
        info = self.media._store_private_image(jpeg_bytes(size=(64, 32)))
        with Image.open(info["full_path"]) as image:
            self.assertEqual(image.format, "PNG")
            self.assertEqual(image.size, (64, 32))


# ---------------------------------------------------------------- service.ask

class _FakeRunImagesStore:
    def __init__(self):
        self.run_images: list[str] = []
        self.executed: list[tuple] = []

    def get_run(self, chat_id):
        return {"status": "queued", "scope": "scope-fixture"}

    def execute(self, sql, args=()):
        self.executed.append((sql, args))
        if "INSERT INTO run_images" in sql:
            self.run_images.append(args[0])
        return 1

    def rows(self, sql, args=()):
        if "SELECT id FROM run_images" in sql:
            return [{"id": value} for value in self.run_images]
        return []


class _FakeMediaCache:
    def __init__(self):
        self.items: dict[str, bytes] = {}

    def put(self, content, *, private=False):
        digest = hashlib.sha256(content).hexdigest()
        self.items[digest] = content
        return digest

    def info(self, digest):
        return {"full_path": f"/fake-cache/{digest}.png"}

    def lease(self, digest):
        return nullcontext()


class ServiceAskImageBudgetTest(unittest.IsolatedAsyncioTestCase):
    async def run_service(self, *, populate_images: int = 0, call_images=None):
        store = _FakeRunImagesStore()
        cache = _FakeMediaCache()
        archived: list[tuple] = []
        created: list = []

        async def archive(*args, **kwargs):
            archived.append((args, kwargs))

        async def catch_up(*args, **kwargs):
            return "ctx", 0

        class _Broker:
            def __init__(self, *args, **kwargs):
                pass

        class _Group:
            instance = None

            def __init__(self, *args, **kwargs):
                type(self).instance = self

        async def run_stub(**kwargs):
            group = _Group.instance
            for index in range(populate_images):
                group.pin_image({
                    "image_id": f"img{index}",
                    "full_path": f"/tmp/pinned-{index}.png",
                    "storage": "resource",
                })
            if populate_images >= 20:
                with self.assertRaises(ValueError) as caught:
                    group.pin_image({
                        "image_id": "img-overflow",
                        "full_path": "/tmp/pinned-overflow.png",
                        "storage": "resource",
                    })
                created.append(str(caught.exception))
            if populate_images:
                # The image-only fallback wording requires a recorded send.
                store.execute('INSERT INTO run_images(id,run_id,digest,caption) '
                              'VALUES(?,?,?,?)', ("img", "run-fixture", "digest", ""))
            if call_images is not None:
                await call_images(kwargs["on_images"])
            # No assistant text: exercises the image-only fallback wording.
            return {"messages": [], "tools": []}

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.dict(os.environ, {"CS_AI_STATE_DIR": tmp}),
            patch.object(service, "register",
                         return_value={"status": "queued", "scope": "scope-fixture"}),
            patch.object(service, "state_store", return_value=store),
            patch.object(service, "media_cache", return_value=cache),
            patch.object(service, "recent_scope_image_paths", return_value=[]),
            patch.object(service, "DataBroker", _Broker),
            patch.object(service, "GroupKnowledge", _Group),
            patch.object(service, "catch_up", catch_up),
            patch.object(service, "publish", lambda *args, **kwargs: None),
            patch.object(service, "run_dsh", run_stub),
        ):
            output = await service.ask(
                chat_id="run-fixture", gid="123", uid="456", prompt="hi", persona=None,
                channel="qq", conversation="default", model="deepseek-chat",
                endpoint="https://api.deepseek.com/v1", api_key="sk-fixture",
                factory=object(), chat_history=object(), archive=archive,
            )
        return output, created, store

    async def test_pin_image_allows_twenty_and_rejects_the_21st(self):
        output, errors, _ = await self.run_service(populate_images=20)
        self.assertEqual(errors, ["image budget exhausted (20 per turn)"])
        self.assertEqual(output, "图片已发送。")

    async def test_images_callback_is_capped_at_ten_per_turn(self):
        async def call_images(on_images):
            path = write_image(Path(tempfile.gettempdir()), f"budget-{os.getpid()}.png",
                               png_bytes())
            self.addCleanup(lambda: path.unlink(missing_ok=True))
            for _ in range(10):
                await on_images([{"path": str(path), "caption": ""}])
            with self.assertRaises(ValueError) as caught:
                await on_images([{"path": str(path), "caption": ""}])
            self.assertEqual(str(caught.exception), "每轮最多发送 10 张图片")

        output, _, store = await self.run_service(call_images=call_images)
        self.assertEqual(len(store.run_images), 10)
        self.assertEqual(output, "图片已发送。")


# ---------------------------------------------- QQ forwarding of sent images

def _load_forward_module():
    import importlib.util

    path = REPO / "plugins" / "utils" / "forward.py"
    spec = importlib.util.spec_from_file_location("csbot_forward_imgsend", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class _SendBot:
    self_id = "999"

    def __init__(self):
        self.forward_calls = []
        self.direct_calls = []

    async def call_api(self, api, **kwargs):
        if api != "send_group_forward_msg":
            raise AssertionError(f"unexpected api {api}")
        self.forward_calls.append(kwargs)
        return {"message_id": 4242}

    async def send_group_msg(self, *, group_id, message):
        self.direct_calls.append((group_id, message))
        return {"message_id": 4343}


class ForwardSegmentCompatibilityTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.forward = _load_forward_module()
        from nonebot.adapters.onebot.v11 import Message, MessageSegment

        self.Message = Message
        self.MessageSegment = MessageSegment

    def test_caption_message_and_plain_segment_never_enter_a_forward(self):
        bot = _SendBot()
        image = self.MessageSegment.image(png_bytes())
        captioned = self.Message([
            self.MessageSegment.text("每月胜率"),
            self.MessageSegment.image(png_bytes()),
        ])
        ok, _ = asyncio.run(self.forward.send_long_group_text(
            bot, "123", "正文" * 250, title="CSBot AI 回复", node_nickname="CSBot AI",
            prompt_text="用户提问", prompt_user_id="456", always_forward=True,
            extra_image_segments=[captioned, image]))
        self.assertFalse(ok)
        self.assertFalse(bot.forward_calls)
        result = asyncio.run(self.forward.send_or_forward_group_text(
            bot, "123", "正文" * 250, title="CSBot AI 回复",
            extra_image_segments=[captioned, image]))
        self.assertEqual(result["message_id"], 4343)
        sent = str(bot.direct_calls[0][1])
        self.assertIn("每月胜率", sent)
        self.assertIn("image", sent)

    def test_short_direct_path_accepts_mixed_segments(self):
        bot = _SendBot()
        image = self.MessageSegment.image(png_bytes())
        captioned = self.Message([self.MessageSegment.text("图注"), image])
        result = asyncio.run(self.forward.send_or_forward_group_text(
            bot, "123", "短回复", extra_image_segments=[captioned, image]))
        self.assertEqual(result["message_id"], 4343)
        self.assertFalse(bot.forward_calls)
        sent = str(bot.direct_calls[0][1])
        self.assertIn("短回复", sent)
        self.assertIn("图注", sent)


class CsAiWiringTest(unittest.TestCase):
    """含图回复只能走直发；合并转发的图片卡片会跨会话裂图。"""

    def setUp(self):
        self.source = (REPO / "plugins" / "cs_ai" / "__init__.py").read_text(encoding="utf-8")

    def test_image_replies_never_use_a_merged_forward(self):
        self.assertNotIn("AI_FORWARD_MIN_IMAGES", self.source)
        self.assertIn("if image_items:", self.source)
        self.assertIn("await send_group_image_reply(", self.source)
        self.assertNotIn("len(image_items) >=", self.source)

    def test_forward_timeout_is_not_retried_as_a_direct_send(self):
        self.assertIn("except ForwardDeliveryUnknown:", self.source)
        self.assertIn("return None", self.source)

    def test_captions_stay_with_their_direct_images(self):
        self.assertIn(
            "caption if caption and caption not in reply_plan.body else \"\"", self.source)

    def test_short_reply_prefixes_the_caption_and_keeps_order(self):
        self.assertIn("'SELECT digest, caption FROM run_images WHERE run_id=? ORDER BY rowid'",
                      self.source)
        self.assertIn("待发送的原图已淘汰，未发送低清替代图。", self.source)


# ------------------------------------------------------------------ bridges

class BridgeToolingTest(unittest.TestCase):
    def test_send_image_is_registered_and_guarded_in_both_bridges(self):
        for name in ("bridge.mjs", "daemon-bridge.mjs"):
            with self.subTest(bridge=name):
                source = (REPO / "ai_runtime" / "dsh" / name).read_text(encoding="utf-8")
                self.assertRegex(source, r"name:\s*'send_image'")
                self.assertIn("Image sending budget exhausted", source)
                self.assertIn("outside the authorized readable images", source)
                self.assertIn("16", source)
                self.assertIn("send_image", source)
                # generate_image must no longer promise automatic delivery, and
                # only send_image keeps the optional caption field.
                self.assertNotIn("automatically deliver it with your reply", source)
                self.assertEqual(
                    len(re.findall(r"Optional short caption \(<=120 chars\)\.", source)),
                    1,
                )

    def test_bridges_parse_with_node(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("node is not installed")
        for name in ("bridge.mjs", "daemon-bridge.mjs"):
            with self.subTest(bridge=name):
                completed = subprocess.run(
                    [node, "--check", str(REPO / "ai_runtime" / "dsh" / name)],
                    capture_output=True, text=True, timeout=60,
                )
                self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_daemon_bridge_normalizes_windows_path_case(self):
        source = (REPO / "ai_runtime" / "dsh" / "daemon-bridge.mjs").read_text(encoding="utf-8")
        self.assertIn("normalizePathKey", source)
        self.assertIn("CASE_INSENSITIVE_PATHS", source)
        self.assertIn("process.platform === 'win32'", source)


if __name__ == "__main__":
    unittest.main()

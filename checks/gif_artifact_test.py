#!/usr/bin/env python3
"""Offline checks for animated GIF/WebP artifacts through the sandbox chain.

No database, network, Docker container or QQ session is touched. Covered here:

* ``csdata.artifact`` accepts GIF/WebP (animated and uppercase suffixes);
* ``ScriptSandbox._finalize`` preserves animated bytes and frames for both
  ``send=False`` artifacts and ``send=True`` submissions;
* forged GIF/WebP headers and invalid suffixes are rejected;
* an exported ``send=False`` GIF/WebP path flows into ``send_image`` validation
  without being re-encoded to a static frame.
"""
from __future__ import annotations

import base64
from contextlib import redirect_stdout
from io import BytesIO, StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest

from PIL import Image

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from ai_runtime import csdata  # noqa: E402
from ai_runtime.image_send import prepare_send_images  # noqa: E402
from ai_runtime.sandbox import ScriptSandbox  # noqa: E402


def animated_gif_bytes(frames=40, size=(320, 320), duration=70):
    """Build the reported 320x320, 40-frame looping GIF shape."""
    images = [
        Image.new("RGB", size, ((index * 7) % 256, (index * 11) % 256,
                                (index * 17) % 256))
        for index in range(frames)
    ]
    buffer = BytesIO()
    images[0].save(buffer, format="GIF", save_all=True,
                   append_images=images[1:], duration=duration, loop=0,
                   disposal=2)
    return buffer.getvalue()


def animated_webp_bytes(frames=8, size=(64, 64), duration=70):
    images = [
        Image.new("RGB", size, ((index * 9) % 256, (index * 13) % 256,
                                (index * 19) % 256))
        for index in range(frames)
    ]
    buffer = BytesIO()
    images[0].save(buffer, format="WEBP", save_all=True,
                   append_images=images[1:], duration=duration, loop=0,
                   quality=80)
    return buffer.getvalue()


def artifact_line(name, data, *, send=False, caption=""):
    return "CSBOT_ARTIFACT:" + json.dumps({
        "name": name,
        "data": base64.b64encode(data).decode("ascii"),
        "send": bool(send),
        "caption": caption,
    })


def export_artifact(path, **kwargs):
    stdout = StringIO()
    with redirect_stdout(stdout):
        csdata.artifact(str(path), **kwargs)
    lines = [line for line in stdout.getvalue().splitlines()
             if line.startswith("CSBOT_ARTIFACT:")]
    if len(lines) != 1:
        raise AssertionError(f"expected one artifact line, got {lines!r}")
    return json.loads(lines[0].removeprefix("CSBOT_ARTIFACT:"))


class CsdataArtifactTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def test_animated_gif_is_exported_and_can_be_submitted(self):
        raw = animated_gif_bytes()
        path = self.root / "sailor-rabbit.gif"
        path.write_bytes(raw)

        exported = export_artifact(path)
        self.assertEqual(exported["name"], "sailor-rabbit.gif")
        self.assertFalse(exported["send"])
        self.assertEqual(base64.b64decode(exported["data"]), raw)

        submitted = export_artifact(path, send=True, caption="循环动图")
        self.assertTrue(submitted["send"])
        self.assertEqual(submitted["caption"], "循环动图")
        self.assertEqual(base64.b64decode(submitted["data"]), raw)

    def test_animated_webp_is_exported_and_can_be_submitted(self):
        raw = animated_webp_bytes()
        path = self.root / "sailor-rabbit.webp"
        path.write_bytes(raw)

        exported = export_artifact(path, send=True, caption="动图 WebP")
        self.assertTrue(exported["send"])
        self.assertEqual(base64.b64decode(exported["data"]), raw)

    def test_uppercase_suffix_is_accepted(self):
        raw = animated_gif_bytes(frames=6, size=(32, 32))
        path = self.root / "UPPER.GIF"
        path.write_bytes(raw)
        exported = export_artifact(path, send=True)
        self.assertEqual(exported["name"], "UPPER.GIF")
        self.assertEqual(base64.b64decode(exported["data"]), raw)

    def test_unsupported_suffix_and_non_image_send_are_rejected(self):
        bitmap = self.root / "picture.bmp"
        bitmap.write_bytes(b"BM" + b"\x00" * 32)
        with self.assertRaisesRegex(ValueError, "unsupported artifact type"):
            export_artifact(bitmap)

        text = self.root / "notes.txt"
        text.write_text("hello", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Only PNG/JPEG/GIF/WebP"):
            export_artifact(text, send=True)

    def test_two_mib_size_limit_is_unchanged(self):
        oversized = self.root / "huge.gif"
        oversized.write_bytes(b"x" * (2 * 1024**2 + 1))
        with self.assertRaisesRegex(ValueError, "<=2 MiB"):
            export_artifact(oversized)


class SandboxArtifactTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.box = ScriptSandbox(lambda request: None, self.root / "artifacts")

    def finalize(self, *lines):
        return self.box._finalize(0, "\n".join(lines))

    def test_animated_gif_send_keeps_all_frames(self):
        raw = animated_gif_bytes()
        result = self.finalize(
            "hello",
            artifact_line("sailor-rabbit.gif", raw, send=True, caption="循环"),
        )
        self.assertEqual(result["exit_code"], 0)
        self.assertEqual(result["output"], "hello")
        self.assertEqual(len(result["artifacts"]), 1)
        self.assertEqual(len(result["deliver_images"]), 1)

        path = Path(result["artifacts"][0])
        self.assertTrue(path.name.endswith("-sailor-rabbit.gif"))
        self.assertEqual(path.read_bytes(), raw)
        self.assertEqual(result["deliver_images"][0]["path"], str(path.resolve()))
        self.assertEqual(result["deliver_images"][0]["caption"], "循环")

        with Image.open(path) as image:
            self.assertEqual(image.format, "GIF")
            self.assertEqual(image.size, (320, 320))
            self.assertEqual(image.n_frames, 40)
            self.assertEqual(image.info.get("loop"), 0)
            self.assertEqual(image.info.get("duration"), 70)
            image.verify()
        # verify() must not damage the file or its animation metadata.
        with Image.open(path) as image:
            self.assertEqual(image.n_frames, 40)
            self.assertEqual(image.info.get("loop"), 0)
            for frame in (0, 1, 39):
                image.seek(frame)
                self.assertEqual(image.info.get("duration"), 70)
        self.assertEqual(path.read_bytes(), raw)

    def test_animated_webp_send_keeps_all_frames(self):
        raw = animated_webp_bytes()
        result = self.finalize(
            artifact_line("animation.webp", raw, send=True, caption="WebP"),
        )
        self.assertEqual(len(result["artifacts"]), 1)
        self.assertEqual(len(result["deliver_images"]), 1)
        path = Path(result["artifacts"][0])
        self.assertEqual(path.read_bytes(), raw)

        with Image.open(path) as image:
            self.assertEqual(image.format, "WEBP")
            self.assertEqual(image.n_frames, 8)
            self.assertEqual(image.info.get("loop"), 0)
            image.verify()
        with Image.open(path) as image:
            self.assertEqual(image.n_frames, 8)
        self.assertEqual(path.read_bytes(), raw)

    def test_uppercase_suffix_is_accepted_and_sent(self):
        raw = animated_gif_bytes(frames=5, size=(32, 32))
        result = self.finalize(
            artifact_line("ANIMATION.GIF", raw, send=True),
        )
        self.assertEqual(len(result["deliver_images"]), 1)
        self.assertEqual(Path(result["deliver_images"][0]["path"]).read_bytes(), raw)

    def test_send_false_exports_deliverable_gif_without_marking_it(self):
        raw = animated_gif_bytes()
        result = self.finalize(
            artifact_line("sailor-rabbit.gif", raw),
        )
        self.assertEqual(len(result["artifacts"]), 1)
        self.assertEqual(result["deliver_images"], [])

        allowed = set(result["artifacts"])
        prepared = prepare_send_images(
            [{"path": result["artifacts"][0], "caption": "循环动图"}],
            allowed_image_paths=allowed,
        )
        self.assertEqual(len(prepared), 1)
        self.assertEqual(prepared[0]["format"], "GIF")
        self.assertEqual(prepared[0]["caption"], "循环动图")
        path = Path(prepared[0]["path"])
        self.assertEqual(path.read_bytes(), raw)
        with Image.open(path) as image:
            self.assertEqual(image.n_frames, 40)
            self.assertEqual(image.info.get("loop"), 0)

    def test_send_false_webp_flows_to_send_image(self):
        raw = animated_webp_bytes()
        result = self.finalize(
            artifact_line("animation.webp", raw),
        )
        prepared = prepare_send_images(
            [{"path": result["artifacts"][0]}],
            allowed_image_paths=set(result["artifacts"]),
        )
        self.assertEqual(prepared[0]["format"], "WEBP")
        self.assertEqual(Path(prepared[0]["path"]).read_bytes(), raw)

    def test_forged_gif_and_webp_headers_are_rejected(self):
        cases = (
            ("fake.gif", b"GIF89a" + b"0" * 64),
            ("fake.webp", b"RIFF0000WEBP" + b"0" * 64),
        )
        for name, payload in cases:
            with self.subTest(name=name):
                with self.assertRaisesRegex(ValueError, "invalid image content"):
                    self.finalize(
                        artifact_line(name, payload, send=True),
                    )

    def test_invalid_artifact_suffix_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "invalid artifact name"):
            self.finalize(
                artifact_line("payload.exe", b"MZ", send=False),
            )


class CsdataInjectionTest(unittest.TestCase):
    def test_csdata_is_baked_into_the_sandbox_image(self):
        dockerfile = (REPO / "ai_runtime" / "sandbox.Dockerfile").read_text(
            encoding="utf-8")
        self.assertIn("COPY csdata.py /opt/csdata.py", dockerfile)
        self.assertIn("ENV PYTHONPATH=/opt", dockerfile)
        sandbox_source = (REPO / "ai_runtime" / "sandbox.py").read_text(
            encoding="utf-8")
        proxy_source = (REPO / "scripts" / "sandbox_proxy.py").read_text(
            encoding="utf-8")
        # /opt/csdata.py is part of the image, not a live bind mount.
        self.assertNotIn("dst=/opt/csdata.py", sandbox_source)
        self.assertNotIn("dst=/opt/csdata.py", proxy_source)


if __name__ == "__main__":
    unittest.main(verbosity=2)

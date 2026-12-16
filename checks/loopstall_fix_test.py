"""Offline checks for the 2026-12-16 event-loop stall and ERROR debounce fixes.

No database, network, NoneBot driver or real QQ message is used.
"""
from __future__ import annotations

import ast
import asyncio
import importlib.util
import json
import sys
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

ROOT = Path(__file__).parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def extract_function(relative_path: str, name: str, namespace: dict):
    path = ROOT / relative_path
    tree = ast.parse(path.read_text(encoding="utf-8"))
    node = next(
        item for item in tree.body
        if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name == name
    )
    node.decorator_list = []
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)
    return namespace[name]


def extract_method(relative_path: str, class_name: str, method_name: str, namespace: dict):
    path = ROOT / relative_path
    tree = ast.parse(path.read_text(encoding="utf-8"))
    cls = next(item for item in tree.body if isinstance(item, ast.ClassDef) and item.name == class_name)
    node = next(
        item for item in cls.body
        if isinstance(item, ast.AsyncFunctionDef) and item.name == method_name
    )
    node.decorator_list = []
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)
    return namespace[method_name]


def load_catalog_modules():
    plugin = ROOT / "plugins" / "hltv_watcher"
    package_name = "loopstall_hltv_package"
    if package_name not in sys.modules:
        package = SimpleNamespace(__path__=[str(plugin)])
        sys.modules[package_name] = package
    spec = importlib.util.spec_from_file_location(f"{package_name}.logic", plugin / "logic.py")
    logic = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = logic
    sys.modules[f"{package_name}.logic"] = logic
    spec.loader.exec_module(logic)
    spec = importlib.util.spec_from_file_location(
        f"{package_name}.catalog_logic", plugin / "catalog_logic.py"
    )
    catalog = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = catalog
    spec.loader.exec_module(catalog)
    return logic, catalog


LOGIC, CATALOG = load_catalog_modules()


class FakeHTTPException(Exception):
    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


class LogCapture:
    def __init__(self):
        self.infos: list[str] = []
        self.warnings: list[str] = []
        self.errors: list[str] = []
        self.debugs: list[str] = []

    def info(self, message, *args, **kwargs):
        self.infos.append(str(message))

    def warning(self, message, *args, **kwargs):
        self.warnings.append(str(message))

    def error(self, message, *args, **kwargs):
        self.errors.append(str(message))

    def debug(self, message, *args, **kwargs):
        self.debugs.append(str(message))


class FailingResponse:
    async def __aenter__(self):
        raise TimeoutError()

    async def __aexit__(self, *exc):
        return False


class FakeSession:
    def __init__(self, timeout):
        self.timeout = timeout

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def get(self, _url):
        return FailingResponse()


class SteamLoggingTests(unittest.IsolatedAsyncioTestCase):
    def _namespace(self, log_error: bool, logger: LogCapture):
        aiohttp = SimpleNamespace(
            ClientTimeout=lambda **kwargs: kwargs,
            ClientSession=FakeSession,
        )
        namespace = {
            "aiohttp": aiohttp,
            "config": SimpleNamespace(cs_steam_monitor_url="http://127.0.0.1:5555/api/friends/status"),
            "logger": logger,
            "HTTPException": FakeHTTPException,
        }
        extract_function(
            "plugins/cs_server/__init__.py",
            "_describe_steam_status_exception",
            namespace,
        )
        return extract_function(
            "plugins/cs_server/__init__.py",
            "_fetch_steam_status_payload",
            namespace,
        )

    async def test_default_caller_still_logs_error_and_names_timeout(self):
        logger = LogCapture()
        fetch = self._namespace(True, logger)
        with self.assertRaises(FakeHTTPException) as caught:
            await fetch()
        self.assertEqual(caught.exception.detail, "拉取状态失败: TimeoutError")
        self.assertEqual(logger.errors, ["Fetch steam monitor failed"])

    async def test_watcher_can_suppress_function_level_error(self):
        logger = LogCapture()
        fetch = self._namespace(False, logger)
        with self.assertRaises(FakeHTTPException) as caught:
            await fetch(log_error=False)
        self.assertEqual(caught.exception.detail, "拉取状态失败: TimeoutError")
        self.assertEqual(logger.errors, [])
        self.assertEqual(len(logger.debugs), 1)

    def _job(self, logger: LogCapture, side_effect):
        namespace = {
            "logger": logger,
            "HTTPException": FakeHTTPException,
            "db_val": SimpleNamespace(get_all_steamid=AsyncMock(return_value=[])),
            "_fetch_steam_status_payload": AsyncMock(side_effect=side_effect),
            "_STEAM_STATUS_CONSECUTIVE_FAILURES": 0,
            "_STEAM_STATUS_ALERT_THRESHOLD": 3,
            "time": time,
        }
        return extract_function(
            "plugins/cs_watcher/__init__.py",
            "cs_watcher_job",
            namespace,
        ), namespace

    async def test_three_consecutive_failures_only_raise_at_threshold(self):
        logger = LogCapture()
        job, namespace = self._job(
            logger,
            FakeHTTPException(502, "拉取状态失败: TimeoutError"),
        )
        await job()
        await job()
        self.assertEqual(len(logger.warnings), 2)
        self.assertEqual(logger.errors, [])
        self.assertEqual(namespace["_STEAM_STATUS_CONSECUTIVE_FAILURES"], 2)
        with self.assertRaises(FakeHTTPException):
            await job()
        self.assertEqual(namespace["_STEAM_STATUS_CONSECUTIVE_FAILURES"], 3)

    async def test_success_resets_consecutive_failure_counter(self):
        logger = LogCapture()
        job, namespace = self._job(
            logger,
            [
                FakeHTTPException(502, "拉取状态失败: TimeoutError"),
                {"data": []},
            ],
        )
        await job()
        self.assertEqual(namespace["_STEAM_STATUS_CONSECUTIVE_FAILURES"], 1)
        await job()
        self.assertEqual(namespace["_STEAM_STATUS_CONSECUTIVE_FAILURES"], 0)
        self.assertIn(
            "Steam 状态接口已恢复（此前连续异常 1 次）",
            logger.infos,
        )


class CatalogLogicTests(unittest.TestCase):
    teams = (
        ("t1", "TYLOO", "logo1"),
        ("t2", "FaZe Clan", ""),
        ("t3", "Lynn Vision", ""),
    )
    sources = (
        ("t1", "csgo_tm_1"),
        ("t2", "csgo_tm_2"),
        ("t3", "csgo_tm_3"),
    )
    aliases = (
        ("t1", "tyloo"),
        ("t1", "天禄"),
        ("t2", "fazeclan"),
        ("t3", "lvg"),
    )

    def test_exact_and_substring_team_search(self):
        exact = CATALOG.search_team_catalog(self.teams, self.sources, self.aliases, "天禄")
        self.assertEqual([item["id"] for item in exact], ["t1"])
        self.assertTrue(exact[0]["exact"])
        by_source = CATALOG.search_team_catalog(
            self.teams, self.sources, self.aliases, "csgo_tm_2"
        )
        self.assertEqual([item["id"] for item in by_source], ["t2"])
        substring = CATALOG.search_team_catalog(
            self.teams, self.sources, self.aliases, "vision"
        )
        self.assertEqual([item["id"] for item in substring], ["t3"])
        self.assertFalse(substring[0]["exact"])

    def test_default_ids_requires_exactly_one_exact_team(self):
        ids = CATALOG.default_team_ids(
            self.teams,
            self.sources,
            self.aliases,
            ["TYLOO", "天禄", "FaZe Clan", "unknown", ""],
        )
        self.assertEqual(ids, {"t1", "t2"})
        ambiguous = CATALOG.default_team_ids(
            self.teams,
            self.sources,
            (("t1", "same"), ("t2", "same")),
            ["same"],
        )
        self.assertEqual(ambiguous, set())

    def test_event_selection_keeps_followed_major_and_manual_agents(self):
        now = 1_000_000
        events = (
            LOGIC.EventInfo(
                event_id=1, name="major", grade="1", status="live",
                start_ts=now - 10, end_ts=now + 1000,
            ),
            LOGIC.EventInfo(
                event_id=2, name="follower", status="live",
                start_ts=now - 10, end_ts=now + 1000,
                team_refs=({"external_id": "csgo_tm_1"},),
            ),
            LOGIC.EventInfo(
                event_id=3, name="old", status="past",
                start_ts=now - 1000, end_ts=now - 10_000,
            ),
        )
        selected = CATALOG.select_watched_events(
            events, self.sources, {"t1"}, [999], now
        )
        self.assertEqual([event.event_id for event in selected], [999, 1, 2])
        self.assertEqual(selected[0].status, "live")

    def test_event_payloads_decode_off_loop_helper(self):
        event = LOGIC.EventInfo(event_id=7, name="cached", status="live")
        decoded = CATALOG.parse_event_payloads([json.dumps(event.to_dict())])
        self.assertEqual(decoded[0].event_id, 7)
        self.assertEqual(decoded[0].name, "cached")


class EventLoopResponsivenessTests(unittest.IsolatedAsyncioTestCase):
    async def _assert_offloaded(self, callable_obj, *args):
        ticks: list[int] = []
        stopped: list[bool] = []

        async def ticker():
            while not stopped:
                ticks.append(1)
                await asyncio.sleep(0.005)

        task = asyncio.create_task(ticker())
        try:
            await callable_obj(*args)
        finally:
            stopped.append(True)
            await task
        self.assertGreater(len(ticks), 3, "blocking work must run off the event loop")

    async def test_schedule_search_filtering_runs_in_worker_thread(self):
        def slow_search(*_args):
            time.sleep(0.2)
            return []

        namespace = {
            "asyncio": asyncio,
            "search_team_catalog": slow_search,
        }
        search = extract_method(
            "plugins/hltv_watcher/store.py", "ScheduleStore", "search", namespace
        )

        class FakeStore:
            async def _team_catalog(self):
                return ((), (), ())

        fake = FakeStore()
        fake.search = search.__get__(fake, FakeStore)
        await self._assert_offloaded(fake.search, "TYLOO")

    async def test_schedule_watched_filtering_runs_in_worker_thread(self):
        def slow_select(*_args):
            time.sleep(0.2)
            return []

        namespace = {
            "asyncio": asyncio,
            "select_watched_events": slow_select,
            "time": time,
        }
        watched = extract_method(
            "plugins/hltv_watcher/store.py", "ScheduleStore", "watched", namespace
        )

        class FakeStore:
            async def default_ids(self, _names):
                return {"t1"}

            async def _followed_team_ids(self):
                return set()

            async def _team_catalog(self):
                return ((), (("t1", "csgo_tm_1"),), ())

            async def _event_catalog(self):
                return ()

        fake = FakeStore()
        fake.watched = watched.__get__(fake, FakeStore)
        await self._assert_offloaded(fake.watched, ["TYLOO"], [])

    async def test_chat_history_cpu_wrappers_are_off_loop(self):
        def slow(*_args, **_kwargs):
            time.sleep(0.15)
            return ("[]", "summary")

        for function_name in ("_chunk_features_async", "_span_features_async"):
            with self.subTest(function=function_name):
                target = "_chunk_features" if function_name.startswith("_chunk") else "_span_features"
                namespace = {"asyncio": asyncio, target: slow}
                wrapper = extract_function(
                    "plugins/chat_history/__init__.py", function_name, namespace
                )
                if function_name == "_chunk_features_async":
                    await self._assert_offloaded(wrapper, "text")
                else:
                    await self._assert_offloaded(wrapper, "text", ("term",))

    async def test_chat_history_lexicon_wrappers_are_off_loop(self):
        def slow(*_args, **_kwargs):
            time.sleep(0.15)
            return {}

        targets = {
            "_lexicon_stats_async": "_accumulate_lexicon_stats",
            "_select_lexicon_terms_async": "_select_lexicon_terms",
            "_add_jieba_words_async": "_add_jieba_words",
        }
        for function_name, target in targets.items():
            with self.subTest(function=function_name):
                namespace = {"asyncio": asyncio, target: slow}
                wrapper = extract_function(
                    "plugins/chat_history/__init__.py", function_name, namespace
                )
                if function_name == "_lexicon_stats_async":
                    await self._assert_offloaded(wrapper, [], {}, {}, {})
                elif function_name == "_select_lexicon_terms_async":
                    await self._assert_offloaded(wrapper, {}, {}, 1)
                else:
                    await self._assert_offloaded(wrapper, ("term",))

    def test_blocking_paths_are_wired_to_the_async_wrappers(self):
        hltv = (ROOT / "plugins/hltv_watcher/get5e.py").read_text(encoding="utf-8")
        for needle in (
            "await asyncio.to_thread(json.loads, raw)",
            "await asyncio.to_thread(parse_event_list, payload)",
            "await asyncio.to_thread(_parse_event_schedule, event_id",
            "await asyncio.to_thread(parse_finished_matches",
        ):
            self.assertIn(needle, hltv)
        history = (ROOT / "plugins/chat_history/__init__.py").read_text(encoding="utf-8")
        for needle in (
            "await _chunk_features_async(text)",
            "await _span_features_async(",
            "await _lexicon_stats_async(rows",
            "await _select_lexicon_terms_async(",
            "await _add_jieba_words_async(terms)",
        ):
            self.assertIn(needle, history)
        outgoing = (ROOT / "plugins/allmsg/outgoing.py").read_text(encoding="utf-8")
        for needle in (
            "await asyncio.to_thread(freeze_message, raw)",
            "await asyncio.to_thread(\n        store.rows,",
            "await asyncio.to_thread(\n                store.execute,",
        ):
            self.assertIn(needle, outgoing)


if __name__ == "__main__":
    unittest.main()

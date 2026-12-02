import importlib.util
from pathlib import Path
import sys
import unittest


# logic.py now reuses ai_runtime.persona for the cs_ai_persona validator.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

LOGIC_PATH = Path(__file__).parents[1] / "plugins" / "runtime_config" / "logic.py"
SPEC = importlib.util.spec_from_file_location("runtime_config_logic", LOGIC_PATH)
assert SPEC and SPEC.loader
LOGIC = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = LOGIC
SPEC.loader.exec_module(LOGIC)


class RuntimeConfigLogicTest(unittest.TestCase):
    def setUp(self) -> None:
        self.definition = LOGIC.get_definition("hltv_event_id_list")

    def test_integer_list_round_trip(self) -> None:
        value, encoded = LOGIC.encode_value(self.definition, [101, 202])

        self.assertEqual(value, [101, 202])
        self.assertEqual(encoded, "[101,202]")
        self.assertEqual(LOGIC.decode_value(self.definition, encoded), [101, 202])

    def test_string_event_id_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "integer_list"):
            LOGIC.encode_value(self.definition, ["101"])

    def test_non_positive_event_id_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "integer_list"):
            LOGIC.encode_value(self.definition, [0])

    def test_invalid_stored_json_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "JSON"):
            LOGIC.decode_value(self.definition, "not-json")

    def test_unknown_config_key_is_rejected(self) -> None:
        with self.assertRaisesRegex(KeyError, "未知的热配置项"):
            LOGIC.get_definition("missing")

    def test_season_values_round_trip(self) -> None:
        for key in ("cs_season_id", "cs_last_season_id"):
            with self.subTest(key=key):
                definition = LOGIC.get_definition(key)
                value, encoded = LOGIC.encode_value(definition, "S42")
                self.assertEqual(value, "S42")
                self.assertEqual(LOGIC.decode_value(definition, encoded), "S42")

    def test_invalid_season_values_rejected(self) -> None:
        for key in ("cs_season_id", "cs_last_season_id"):
            definition = LOGIC.get_definition(key)
            for value in ("", " ", "s21", "S0", "S-1", "S01", 21, True, ["S21"], "S21' OR 1=1 --"):
                with self.subTest(key=key, value=value):
                    with self.assertRaises(ValueError):
                        LOGIC.encode_value(definition, value)

    def test_ai_model_round_trip_strips_outer_whitespace(self) -> None:
        definition = LOGIC.get_definition("cs_ai_model")
        value, encoded = LOGIC.encode_value(definition, "  model-v2  ")

        self.assertEqual(value, "model-v2")
        self.assertEqual(encoded, '"model-v2"')
        self.assertEqual(LOGIC.decode_value(definition, encoded), "model-v2")

    def test_empty_ai_model_is_rejected(self) -> None:
        definition = LOGIC.get_definition("cs_ai_model")
        for value in ("", "   ", 123, None, ["model"]):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    LOGIC.encode_value(definition, value)

    def test_time_locations_round_trip(self) -> None:
        definition = LOGIC.get_definition("cs_time_locations")
        locations = {" 北京 ": " Asia/Shanghai ", "纽约": "America/New_York"}

        value, encoded = LOGIC.encode_value(definition, locations)

        self.assertEqual(value, {"北京": "Asia/Shanghai", "纽约": "America/New_York"})
        self.assertEqual(LOGIC.decode_value(definition, encoded), value)

    def test_invalid_time_locations_are_rejected(self) -> None:
        definition = LOGIC.get_definition("cs_time_locations")
        for value in ({"北京": 8}, {"": "Asia/Shanghai"}, [], "Asia/Shanghai"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    LOGIC.encode_value(definition, value)

    def test_live_watch_list_round_trip(self) -> None:
        definition = LOGIC.get_definition("live_watch_list")
        value, encoded = LOGIC.encode_value(
            definition,
            [" dy_6657 ", "bili_1883358196"],
        )

        self.assertEqual(value, ["dy_6657", "bili_1883358196"])
        self.assertEqual(LOGIC.decode_value(definition, encoded), value)

    def test_invalid_live_watch_list_is_rejected(self) -> None:
        definition = LOGIC.get_definition("live_watch_list")
        for value in ([""], [123], {}, "dy_6657"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    LOGIC.encode_value(definition, value)

    def test_followed_teams_round_trip(self) -> None:
        definition = LOGIC.get_definition("hltv_followed_teams")
        value, encoded = LOGIC.encode_value(
            definition,
            [" TYLOO ", "LVG", "FaZe", "BC.Game"],
        )

        self.assertEqual(value, ["TYLOO", "LVG", "FaZe", "BC.Game"])
        self.assertEqual(
            LOGIC.decode_value(definition, encoded),
            ["TYLOO", "LVG", "FaZe", "BC.Game"],
        )

    def test_invalid_followed_teams_are_rejected(self) -> None:
        definition = LOGIC.get_definition("hltv_followed_teams")
        for value in ([""], [123], {}, "TYLOO", None):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    LOGIC.encode_value(definition, value)

    def test_birthday_overrides_round_trip_and_normalize(self) -> None:
        definition = LOGIC.get_definition("birthday_overrides")

        value, encoded = LOGIC.encode_value(
            definition,
            {" 123456 ": " 7-1 ", "234567": "NONE", "345678": "02-29"},
        )

        self.assertEqual(
            value, {"123456": "07-01", "234567": "none", "345678": "02-29"}
        )
        self.assertEqual(LOGIC.decode_value(definition, encoded), value)
        self.assertEqual(
            LOGIC.decode_value(definition, "{}"),
            {},
        )

    def test_invalid_birthday_overrides_are_rejected(self) -> None:
        definition = LOGIC.get_definition("birthday_overrides")
        for value in (
            {"123456": "02-30"},
            {"123456": "04-31"},
            {"123456": "13-01"},
            {"123456": "00-10"},
            {"123": "07-10"},
            {"1234567890123": "07-10"},
            {"123456": "07/10"},
            {"123456": "明天"},
            {"123456": 710},
            {123456: "07-10"},
            [],
            "07-10",
            None,
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    LOGIC.encode_value(definition, value)
        self.assertEqual(definition.default, {})

    def test_ai_blocked_users_round_trip_and_normalize(self) -> None:
        definition = LOGIC.get_definition("cs_ai_blocked_users")

        value, encoded = LOGIC.encode_value(
            definition,
            [" 2864405242 ", "123456", "2864405242", "123456"],
        )

        self.assertEqual(value, ["2864405242", "123456"])
        self.assertEqual(encoded, '["2864405242","123456"]')
        self.assertEqual(LOGIC.decode_value(definition, encoded), value)
        self.assertEqual(LOGIC.decode_value(definition, "[]"), [])
        self.assertEqual(definition.default, [])
        self.assertEqual(definition.value_type, "string_list")

    def test_invalid_ai_blocked_users_are_rejected(self) -> None:
        definition = LOGIC.get_definition("cs_ai_blocked_users")
        for value in (
            ["", "   "],
            ["2864405242", ""],
            ["2864405242", "   "],
            ["abc123"],
            ["2864405242", "2864405242; DROP TABLE x"],
            ["2864405242", "+2864405242"],
            ["2864405242", "28644 05242"],
            [2864405242],
            [True],
            [None],
            "2864405242",
            "2864405242,123456",
            {"2864405242": "blocked"},
            None,
            [str(number) for number in range(10**5, 10**5 + 201)],
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    LOGIC.encode_value(definition, value)


if __name__ == "__main__":
    unittest.main()

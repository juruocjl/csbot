"""Major 淘汰赛作业的共享纯逻辑。

这里同时收口两件事：

1. 作业合法性校验（``validate_playoff_bracket``）；
2. 淘汰赛赛果解析（``resolve_playoff_matches`` / ``resolve_playoff_games``）。

赛果解析必须按**晋级图谱**匹配八强赛 / 半决赛 / 总决赛，而不是按固定场次下标
硬切片：PGL 新加坡 Major 2026 在决赛前多了一场**季军赛**，季军赛会占掉
``result[39]``，把真正的总决赛顶到 ``result[40]``。按图谱匹配后，季军赛
（双方为半决赛败者）会被自动忽略，无论它排在总决赛之前、之后，还是某届赛事
根本没有季军赛。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Sequence

PLAYOFF_CATEGORIES = ["4强", "2强", "冠军"]
PLAYOFF_CATEGORY_SLOTS = {
    "4强": 4,
    "2强": 2,
    "冠军": 1,
}
PLAYOFF_STATUS_LABELS = {
    "correct": "对",
    "wrong": "错",
    "pending": "待定",
}

DEFAULT_PLAYOFF_START_MATCH_COUNT = 33
PLAYOFF_TOTAL_MATCH_COUNT = 7
PLAYOFF_QUAD_MATCH_COUNT = 4
PLAYOFF_SEMI_MATCH_COUNT = 2

PlayoffMatch = tuple[str, str]
TeamResolver = Callable[[str], str]


def playoff_category_status(
    teams: list[str],
    category: str,
    winners: dict[str, list[str]],
    eliminated: set[str],
) -> str:
    slots = PLAYOFF_CATEGORY_SLOTS[category]
    required = (slots + 1) // 2
    picked = teams[:slots]
    if len(picked) < slots:
        return "pending"

    winner_set = set(winners.get(category, []))
    picked_set = set(picked)
    correct_count = len(picked_set & winner_set)
    eliminated_count = sum(1 for team in picked if team in eliminated)
    possible_count = slots - eliminated_count

    if correct_count >= required:
        return "correct"
    if len(winner_set) >= slots:
        return "wrong"
    if possible_count < required:
        return "wrong"
    return "pending"


def validate_playoff_bracket(
    quad: list[str],
    semi: list[str],
    final: list[str],
    matchups: list[list[str]],
) -> str | None:
    if len(quad) != 4 or len(set(quad)) != 4:
        return "4强必须是四支不同队伍"
    if len(semi) != 2 or len(set(semi)) != 2:
        return "2强必须是两支不同队伍"
    if len(final) != 1:
        return "冠军必须是一支队伍"
    if len(matchups) != 4 or any(len(matchup) != 2 for matchup in matchups):
        return "淘汰赛对阵配置不完整"

    matchup_sets = [set(matchup) for matchup in matchups]
    for index, matchup in enumerate(matchup_sets, start=1):
        picked = matchup & set(quad)
        if len(picked) != 1:
            return f"4强必须在第 {index} 场八强赛 {list(matchup)} 中选择且只选择一支队伍"

    upper_half = matchup_sets[0] | matchup_sets[1]
    lower_half = matchup_sets[2] | matchup_sets[3]
    if not set(semi).issubset(set(quad)):
        return "2强必须从你选择的4强队伍中产生"
    if len(set(semi) & upper_half) != 1 or len(set(semi) & lower_half) != 1:
        return "2强必须从两个半区各选择一支队伍"

    if final[0] not in semi:
        return "冠军必须从你选择的2强队伍中产生"
    return None


# --------------------------------------------------------------------------- #
# 淘汰赛赛果解析（八强 / 半决赛 / 总决赛，自动跳过季军赛）
# --------------------------------------------------------------------------- #
def resolve_playoff_start_match_count(
    asset: object,
    default: int = DEFAULT_PLAYOFF_START_MATCH_COUNT,
) -> int:
    """从阶段资产里读取 ``playoff_start_match_count``（瑞士轮场数），默认 33。"""

    if not isinstance(asset, dict):
        return default
    try:
        value = int(asset.get("playoff_start_match_count", default))
    except (TypeError, ValueError):
        return default
    return value if value >= 0 else default


def normalize_playoff_match(
    record: Sequence[object],
    resolve: TeamResolver | None = None,
) -> PlayoffMatch | None:
    """把一条赛果 ``(winner, loser, ...)`` 规范化成 ``(winner, loser)``。

    非法记录（长度不足、非字符串、空串）返回 ``None``，由调用方跳过。
    """

    if not isinstance(record, (list, tuple)) or len(record) < 2:
        return None
    winner, loser = record[0], record[1]
    if not isinstance(winner, str) or not isinstance(loser, str):
        return None
    winner, loser = winner.strip(), loser.strip()
    if not winner or not loser:
        return None
    if resolve is not None:
        winner, loser = resolve(winner), resolve(loser)
    return winner, loser


def playoff_results_from_games(
    games: object,
    start_match_count: int = DEFAULT_PLAYOFF_START_MATCH_COUNT,
    *,
    resolve: TeamResolver | None = None,
    newest_first: bool = True,
) -> list[PlayoffMatch]:
    """把 ``hltvresult{event}`` 的原始赛果切成按时间正序的淘汰赛 ``(winner, loser)``。

    ``hltvresult`` 在 ``local_storage`` 里是**倒序**（最新在前），默认会先反转；
    这里只按瑞士轮场数切掉前段，**不**再按 7 场截断——存在季军赛时淘汰赛实际
    有 8 场，截断会把真正的总决赛丢掉。
    """

    if not isinstance(games, (list, tuple)):
        return []
    chronological = list(reversed(games)) if newest_first else list(games)
    try:
        start = max(0, int(start_match_count))
    except (TypeError, ValueError):
        start = DEFAULT_PLAYOFF_START_MATCH_COUNT

    results: list[PlayoffMatch] = []
    for record in chronological[start:]:
        match = normalize_playoff_match(record, resolve)
        if match is not None:
            results.append(match)
    return results


def normalize_playoff_matchups(matchups: object) -> list[list[str]] | None:
    """校验 4 场八强对阵；不合法时返回 ``None``，调用方回退到「前 4 场」。"""

    if not isinstance(matchups, (list, tuple)) or len(matchups) != PLAYOFF_QUAD_MATCH_COUNT:
        return None
    normalized: list[list[str]] = []
    seen: set[str] = set()
    for matchup in matchups:
        if not isinstance(matchup, (list, tuple)) or len(matchup) != 2:
            return None
        pair: list[str] = []
        for team in matchup:
            if not isinstance(team, str):
                return None
            team = team.strip()
            if not team or team in seen:
                return None
            seen.add(team)
            pair.append(team)
        if pair[0] == pair[1]:
            return None
        normalized.append(pair)
    return normalized


@dataclass
class PlayoffResolution:
    """一次淘汰赛赛果解析结果（季军赛不会出现在任何一轮里）。"""

    quad_matches: list[PlayoffMatch] = field(default_factory=list)
    semi_matches: list[PlayoffMatch] = field(default_factory=list)
    final_matches: list[PlayoffMatch] = field(default_factory=list)
    ignored_matches: list[PlayoffMatch] = field(default_factory=list)

    @property
    def quad_winners(self) -> list[str]:
        return [winner for winner, _ in self.quad_matches]

    @property
    def quad_losers(self) -> list[str]:
        return [loser for _, loser in self.quad_matches]

    @property
    def semi_winners(self) -> list[str]:
        return [winner for winner, _ in self.semi_matches]

    @property
    def semi_losers(self) -> list[str]:
        return [loser for _, loser in self.semi_matches]

    @property
    def final_winners(self) -> list[str]:
        return [winner for winner, _ in self.final_matches]

    @property
    def final_losers(self) -> list[str]:
        return [loser for _, loser in self.final_matches]

    @property
    def winners(self) -> dict[str, list[str]]:
        return {
            "4强": self.quad_winners,
            "2强": self.semi_winners,
            "冠军": self.final_winners,
        }

    @property
    def losers(self) -> dict[str, list[str]]:
        return {
            "4强": self.quad_losers,
            "2强": self.semi_losers,
            "冠军": self.final_losers,
        }

    @property
    def effective_matches(self) -> list[PlayoffMatch]:
        """实际计入作业的淘汰赛场次（八强 + 半决赛 + 总决赛，不含季军赛）。"""

        return [*self.quad_matches, *self.semi_matches, *self.final_matches]

    @property
    def eliminated(self) -> set[str]:
        """严格为八强 / 半决赛 / 总决赛败者集合，季军赛败者不算淘汰。"""

        return {
            *self.quad_losers,
            *self.semi_losers,
            *self.final_losers,
        }

    @property
    def quad_done(self) -> bool:
        return len(self.quad_matches) >= PLAYOFF_QUAD_MATCH_COUNT

    @property
    def semi_done(self) -> bool:
        return len(self.semi_matches) >= PLAYOFF_SEMI_MATCH_COUNT

    @property
    def final_done(self) -> bool:
        return len(self.final_matches) >= 1

    @property
    def finished_match_count(self) -> int:
        """已完成的淘汰赛场数（0..7），季军赛不计数，绝不会出现 8/7。"""

        return len(self.effective_matches)

    @property
    def total_match_count(self) -> int:
        return PLAYOFF_TOTAL_MATCH_COUNT

    @property
    def progress(self) -> str:
        return f"{self.finished_match_count}/{self.total_match_count}"

    def as_dict(self) -> dict[str, object]:
        return {
            "quad_matches": list(self.quad_matches),
            "semi_matches": list(self.semi_matches),
            "final_matches": list(self.final_matches),
            "ignored_matches": list(self.ignored_matches),
            "quad_winners": self.quad_winners,
            "quad_losers": self.quad_losers,
            "semi_winners": self.semi_winners,
            "semi_losers": self.semi_losers,
            "final_winners": self.final_winners,
            "final_losers": self.final_losers,
            "eliminated": sorted(self.eliminated),
            "quad_done": self.quad_done,
            "semi_done": self.semi_done,
            "final_done": self.final_done,
            "finished_match_count": self.finished_match_count,
            "total_match_count": self.total_match_count,
        }


def resolve_playoff_matches(
    playoff_results: Sequence[Sequence[object]],
    matchups: object = None,
) -> PlayoffResolution:
    """按晋级图谱把淘汰赛赛果分成八强 / 半决赛 / 总决赛。

    - ``playoff_results``：按时间正序、队名已归一化的 ``(winner, loser)`` 序列；
    - ``matchups``：可选，4 场八强对阵（前两场上半区、后两场下半区）。

    季军赛（双方是半决赛败者）或其它排位赛既不进入任何一轮，也不会被当成
    总决赛，自动落到 ``ignored_matches``。
    """

    results: list[PlayoffMatch] = []
    for record in playoff_results or []:
        match = normalize_playoff_match(record)
        if match is not None:
            results.append(match)

    used = [False] * len(results)
    bracket = normalize_playoff_matchups(matchups)

    # --- 八强赛 ---------------------------------------------------------- #
    quad_matches: list[PlayoffMatch] = []
    if bracket is not None:
        matched_indices: list[int] = []
        for matchup in bracket:
            target = set(matchup)
            for index, match in enumerate(results):
                if used[index]:
                    continue
                if match[0] != match[1] and set(match) == target:
                    used[index] = True
                    matched_indices.append(index)
                    break
        # 输出按实际比赛时间排序，与 matchups 的书写顺序解耦。
        quad_matches = [results[index] for index in sorted(matched_indices)]
    else:
        # 历史资产（如 2025-budapest）没有 matchups：向后兼容取前 4 场。
        for index in range(min(PLAYOFF_QUAD_MATCH_COUNT, len(results))):
            used[index] = True
            quad_matches.append(results[index])

    quad_winner_set = {winner for winner, _ in quad_matches}

    # --- 半决赛 ---------------------------------------------------------- #
    semi_matches: list[PlayoffMatch] = []
    if bracket is not None:
        halves = [
            set(bracket[0]) | set(bracket[1]),
            set(bracket[2]) | set(bracket[3]),
        ]
        used_halves: set[int] = set()
        for index, match in enumerate(results):
            if used[index]:
                continue
            winner, loser = match
            if winner == loser or winner not in quad_winner_set or loser not in quad_winner_set:
                continue
            for half_index, half in enumerate(halves):
                if half_index in used_halves:
                    continue
                if winner in half and loser in half:
                    used_halves.add(half_index)
                    used[index] = True
                    semi_matches.append(match)
                    break
            if len(semi_matches) >= PLAYOFF_SEMI_MATCH_COUNT:
                break
    elif quad_winner_set:
        for index, match in enumerate(results):
            if used[index]:
                continue
            winner, loser = match
            if winner == loser or winner not in quad_winner_set or loser not in quad_winner_set:
                continue
            used[index] = True
            semi_matches.append(match)
            if len(semi_matches) >= PLAYOFF_SEMI_MATCH_COUNT:
                break
    else:
        # 极端兜底：完全没有八强赛胜者时按老下标取第 5、6 场。
        for index in range(PLAYOFF_QUAD_MATCH_COUNT, PLAYOFF_QUAD_MATCH_COUNT + PLAYOFF_SEMI_MATCH_COUNT):
            if index < len(results) and not used[index]:
                used[index] = True
                semi_matches.append(results[index])

    semi_winner_set = {winner for winner, _ in semi_matches}

    # --- 总决赛（只有双方都是半决赛胜者才算，季军赛自动跳过） ------------- #
    final_matches: list[PlayoffMatch] = []
    if len(semi_matches) >= PLAYOFF_SEMI_MATCH_COUNT and len(semi_winner_set) == 2:
        for index, match in enumerate(results):
            if used[index]:
                continue
            if set(match) == semi_winner_set:
                used[index] = True
                final_matches.append(match)
                break

    ignored_matches = [match for index, match in enumerate(results) if not used[index]]

    return PlayoffResolution(
        quad_matches=quad_matches,
        semi_matches=semi_matches,
        final_matches=final_matches,
        ignored_matches=ignored_matches,
    )


def resolve_playoff_games(
    games: object,
    *,
    matchups: object = None,
    start_match_count: int = DEFAULT_PLAYOFF_START_MATCH_COUNT,
    resolve: TeamResolver | None = None,
    newest_first: bool = True,
) -> PlayoffResolution:
    """``hltvresult`` 原始赛果 -> 淘汰赛解析结果（两个插件共用的唯一入口）。"""

    results = playoff_results_from_games(
        games,
        start_match_count,
        resolve=resolve,
        newest_first=newest_first,
    )
    return resolve_playoff_matches(results, matchups)

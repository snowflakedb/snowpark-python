#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

"""Client-side validation helpers for ``DataFrame.match_recognize``."""

import re
from typing import AbstractSet, Tuple, Union

SYMBOL_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z", re.ASCII)

ROWS_PER_MATCH_SQL = {
    "one": "ONE ROW PER MATCH",
    "all": "ALL ROWS PER MATCH",
    "all_omit_empty": "ALL ROWS PER MATCH OMIT EMPTY MATCHES",
    "all_with_unmatched": "ALL ROWS PER MATCH WITH UNMATCHED ROWS",
}
AFTER_MATCH_SKIP_SQL = {
    "past_last_row": "AFTER MATCH SKIP PAST LAST ROW",
    "to_next_row": "AFTER MATCH SKIP TO NEXT ROW",
}
AFTER_MATCH_SKIP_SYMBOL_SQL = {
    "to_first": "AFTER MATCH SKIP TO FIRST",
    "to_last": "AFTER MATCH SKIP TO LAST",
}

# Tokens that may appear in a pattern. Anything that is not matched is rejected, which
# also guarantees that the pattern cannot carry SQL other than the pattern itself.
_TOKEN_REGEX = re.compile(
    r"""
    (?P<space>\s+)
  | (?P<permute>PERMUTE\s*\()
  | (?P<symbol>[A-Za-z_][A-Za-z0-9_]*)
  | (?P<exclude_open>\{-)
  | (?P<exclude_close>-\})
  | (?P<quantifier>
        (?:[+*?]|\{\s*(?:\d+\s*(?:,\s*\d*\s*)?|,\s*\d+\s*)\})\??
    )
  | (?P<lparen>\()
  | (?P<rparen>\))
  | (?P<alt>\|)
  | (?P<comma>,)
  | (?P<anchor>[\^$])
    """,
    re.VERBOSE | re.IGNORECASE | re.ASCII,
)


def is_valid_symbol(name: str) -> bool:
    return isinstance(name, str) and SYMBOL_PATTERN.match(name) is not None


def parse_pattern(pattern: str) -> Tuple[str, AbstractSet[str], bool]:
    """Validates ``pattern`` against an allowlist of MATCH_RECOGNIZE pattern tokens.

    Returns the pattern with surrounding whitespace removed, the set of upper-cased
    symbols that it references, and whether it contains ``{- -}`` exclusions.
    Raises ``ValueError`` for anything that is not a valid pattern.
    """
    if not isinstance(pattern, str) or not pattern.strip():
        raise ValueError("pattern must be a non-empty string.")

    symbols = set()
    has_exclusion = False
    stack = []  # "group", "permute" or "exclude"
    # kind of the previous token: "start" (nothing that can be quantified or closed),
    # "atom" (can be quantified), "quantifier", "alt", "comma" or "open".
    prev = "start"
    pos = 0

    def fail(reason: str) -> None:
        raise ValueError(
            f"Invalid match_recognize pattern {pattern!r}: {reason} at position {pos}."
        )

    while pos < len(pattern):
        m = _TOKEN_REGEX.match(pattern, pos)
        if m is None:
            fail(f"unexpected character {pattern[pos]!r}")
        kind = m.lastgroup
        text = m.group()
        if stack and stack[-1] == "permute":
            # PERMUTE takes a comma separated list of (quantified) symbols.
            if kind not in ("space", "symbol", "quantifier", "comma", "rparen") or (
                kind == "symbol" and prev not in ("open", "comma")
            ):
                fail(f"{text!r} is not allowed inside PERMUTE(...)")
        if kind == "space":
            pass
        elif kind == "symbol":
            symbols.add(text.upper())
            prev = "atom"
        elif kind == "anchor":
            prev = "atom"
        elif kind == "permute":
            stack.append("permute")
            prev = "open"
        elif kind == "lparen":
            stack.append("group")
            prev = "open"
        elif kind == "exclude_open":
            stack.append("exclude")
            has_exclusion = True
            prev = "open"
        elif kind in ("rparen", "exclude_close"):
            expected = ("group", "permute") if kind == "rparen" else ("exclude",)
            if not stack or stack[-1] not in expected:
                fail(f"unbalanced {text!r}")
            if prev in ("open", "alt", "comma"):
                fail(f"empty or incomplete expression before {text!r}")
            stack.pop()
            prev = "atom"
        elif kind == "alt":
            if prev not in ("atom", "quantifier"):
                fail("'|' without a left operand")
            prev = "alt"
        elif kind == "comma":
            if not stack or stack[-1] != "permute":
                fail("',' is only allowed inside PERMUTE(...)")
            if prev not in ("atom", "quantifier"):
                fail("',' without a preceding symbol")
            prev = "comma"
        else:  # quantifier
            if prev != "atom":
                fail(f"quantifier {text!r} without a preceding symbol or group")
            prev = "quantifier"
        pos = m.end()

    if stack:
        fail("unbalanced parentheses or exclusions")
    if prev in ("alt", "comma", "open", "start"):
        fail("incomplete expression")
    return pattern.strip(), frozenset(symbols), has_exclusion


def normalize_rows_per_match(
    rows_per_match: str,
    has_partition_or_measures: bool,
    has_exclusion: bool,
) -> str:
    if not isinstance(rows_per_match, str) or (
        rows_per_match.lower() not in ROWS_PER_MATCH_SQL
    ):
        raise ValueError(
            f"rows_per_match must be one of {list(ROWS_PER_MATCH_SQL)}, got {rows_per_match!r}."
        )
    mode = rows_per_match.lower()
    if mode == "one" and not has_partition_or_measures:
        raise ValueError(
            "rows_per_match='one' requires partition_by or measures, because "
            "ONE ROW PER MATCH outputs only the partitioning columns and the measures."
        )
    if mode == "all_with_unmatched" and has_exclusion:
        raise ValueError(
            "rows_per_match='all_with_unmatched' cannot be used with '{- -}' "
            "exclusions in the pattern."
        )
    return ROWS_PER_MATCH_SQL[mode]


def normalize_after_match_skip(
    after_match_skip: Union[str, Tuple[str, str]], pattern_symbols: AbstractSet[str]
) -> str:
    allowed = (
        "'past_last_row', 'to_next_row', ('to_first', symbol) or ('to_last', symbol)"
    )
    if isinstance(after_match_skip, str):
        key = after_match_skip.lower()
        if key in AFTER_MATCH_SKIP_SQL:
            return AFTER_MATCH_SKIP_SQL[key]
    elif (
        isinstance(after_match_skip, (tuple, list))
        and len(after_match_skip) == 2
        and isinstance(after_match_skip[0], str)
        and after_match_skip[0].lower() in AFTER_MATCH_SKIP_SYMBOL_SQL
    ):
        symbol = after_match_skip[1]
        if not is_valid_symbol(symbol):
            raise ValueError(
                f"after_match_skip symbol {symbol!r} is not a valid identifier."
            )
        if symbol.upper() not in pattern_symbols:
            raise ValueError(
                f"after_match_skip symbol {symbol!r} does not appear in the pattern."
            )
        return f"{AFTER_MATCH_SKIP_SYMBOL_SQL[after_match_skip[0].lower()]} {symbol.upper()}"
    raise ValueError(
        f"after_match_skip must be one of {allowed}, got {after_match_skip!r}."
    )


def validate_define_symbol(symbol: str, pattern_symbols: AbstractSet[str]) -> str:
    if not is_valid_symbol(symbol):
        raise ValueError(f"define symbol {symbol!r} is not a valid identifier.")
    if symbol.upper() not in pattern_symbols:
        raise ValueError(f"define symbol {symbol!r} does not appear in the pattern.")
    return symbol.upper()


MATCH_RECOGNIZE_OUTSIDE_ERROR = "{} can only be used in the measures and define arguments of DataFrame.match_recognize()."

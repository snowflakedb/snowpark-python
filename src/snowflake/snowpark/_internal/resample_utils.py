#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import datetime
import math
import re
from decimal import Decimal
from typing import Dict, List, Optional, Tuple, Union

# RESAMPLE INCREMENT BY accepts an interval with a single unit, from year to second.
_INTERVAL_UNITS = (
    "year",
    "quarter",
    "month",
    "week",
    "day",
    "hour",
    "minute",
    "second",
)
_INTERVAL_PATTERN = re.compile(
    r"^\s*(\d+)\s*(" + "|".join(_INTERVAL_UNITS) + r")s?\s*$", re.IGNORECASE
)
_TIMEDELTA_UNITS = (("day", 86400), ("hour", 3600), ("minute", 60), ("second", 1))

METADATA_COLUMN_FUNCTIONS = {
    "is_generated": "IS_GENERATED()",
    "bucket_start": "BUCKET_START()",
}


def _interval_sql(count: int, unit: str) -> str:
    if count <= 0:
        raise ValueError(
            f"resample() increment_by must be positive, got: {count} {unit}"
        )
    return f"INTERVAL '{count} {unit}'"


def increment_by_to_sql(
    increment_by: Union[datetime.timedelta, str, int, float, Decimal]
) -> str:
    """Validates ``increment_by`` and returns the SQL of the INCREMENT BY value."""
    if isinstance(increment_by, bool):
        raise TypeError(
            f"resample() increment_by must be a timedelta, an interval str or a number, got: {type(increment_by)}"
        )
    if isinstance(increment_by, datetime.timedelta):
        if increment_by <= datetime.timedelta(0):
            raise ValueError(
                f"resample() increment_by must be positive, got: {increment_by!r}"
            )
        if increment_by.microseconds:
            raise ValueError(
                "resample() increment_by does not support sub-second precision."
            )
        total_seconds = increment_by.days * 86400 + increment_by.seconds
        for unit, size in _TIMEDELTA_UNITS:
            if total_seconds % size == 0:
                return _interval_sql(total_seconds // size, unit)
    if isinstance(increment_by, str):
        match = _INTERVAL_PATTERN.match(increment_by)
        if not match:
            raise ValueError(
                f"resample() increment_by {increment_by!r} is not a valid interval. Use a single "
                f"unit, e.g. '5 minutes'; the supported units are {', '.join(_INTERVAL_UNITS)}."
            )
        return _interval_sql(int(match.group(1)), match.group(2).lower())
    if isinstance(increment_by, (int, float, Decimal)):
        if (
            isinstance(increment_by, (float, Decimal))
            and not math.isfinite(increment_by)
        ) or increment_by <= 0:
            raise ValueError(
                f"resample() increment_by must be a positive finite number, got: {increment_by!r}"
            )
        return str(increment_by)
    raise TypeError(
        f"resample() increment_by must be a timedelta, an interval str or a number, got: {type(increment_by)}"
    )


def normalize_metadata_columns(
    metadata_columns: Optional[Union[List[str], Dict[str, str]]]
) -> List[Tuple[str, Optional[str]]]:
    """Returns the ``(function sql, alias or None)`` pairs of the METADATA_COLUMNS clause.

    ``metadata_columns`` is either a list of metadata column names, or a dict of ``{alias: name}``.
    """
    if metadata_columns is None:
        return []
    if isinstance(metadata_columns, dict):
        items = list(metadata_columns.items())
    elif isinstance(metadata_columns, (list, tuple)):
        items = [(None, name) for name in metadata_columns]
    else:
        raise TypeError(
            f"resample() metadata_columns must be a list or a dict, got: {type(metadata_columns)}"
        )
    result = []
    for alias, name in items:
        key = name.lower() if isinstance(name, str) else name
        if key not in METADATA_COLUMN_FUNCTIONS:
            raise ValueError(
                f"resample() metadata column {name!r} is not supported. "
                f"Use one of: {', '.join(METADATA_COLUMN_FUNCTIONS)}."
            )
        if alias is not None and (not isinstance(alias, str) or not alias):
            raise ValueError(
                f"resample() metadata column alias must be a non-empty str, got: {alias!r}"
            )
        result.append((METADATA_COLUMN_FUNCTIONS[key], alias))
    return result

#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import decimal
import json
import numbers
import os
import re
from dataclasses import dataclass
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Tuple,
    Union,
)

ENGINE_OPTION_PREFIX = "snowpark."
DEFAULT_BATCH_SIZE = 100000


class CaseInsensitiveDict(dict):
    """A dict whose string keys are case-insensitive. Keys are stored lower-cased, as in PySpark."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__()
        for k, v in dict(*args, **kwargs).items():
            self[k] = v

    @staticmethod
    def _key(key: Any) -> Any:
        return key.lower() if isinstance(key, str) else key

    def __setitem__(self, key: Any, value: Any) -> None:
        super().__setitem__(self._key(key), value)

    def __getitem__(self, key: Any) -> Any:
        return super().__getitem__(self._key(key))

    def __delitem__(self, key: Any) -> None:
        super().__delitem__(self._key(key))

    def __contains__(self, key: object) -> bool:
        return super().__contains__(self._key(key))

    def get(self, key: Any, default: Any = None) -> Any:
        return super().get(self._key(key), default)

    def pop(self, key: Any, *args: Any) -> Any:
        return super().pop(self._key(key), *args)

    def setdefault(self, key: Any, default: Any = None) -> Any:
        return super().setdefault(self._key(key), default)

    def update(self, *args: Any, **kwargs: Any) -> None:
        for k, v in dict(*args, **kwargs).items():
            self[k] = v

    def copy(self) -> "CaseInsensitiveDict":
        return CaseInsensitiveDict(self)


def _to_option_string(value: Any) -> Optional[str]:
    # follows pyspark.sql.readwriter.to_str
    if isinstance(value, bool):
        return str(value).lower()
    if value is None:
        return None
    return str(value)


@dataclass
class EngineOptions:
    external_access_integration: Optional[str] = None
    packages: Optional[List[str]] = None
    imports: Optional[List[Union[str, Tuple[str, str]]]] = None
    artifact_repository: Optional[str] = None
    secrets: Optional[Dict[str, str]] = None
    max_workers: Optional[int] = None
    fetch_with_process: bool = False
    batch_size: int = DEFAULT_BATCH_SIZE

    @property
    def use_udtf_ingestion(self) -> bool:
        return self.external_access_integration is not None


def ignored_server_side_options(engine_options: EngineOptions) -> List[str]:
    """The names of the options that only apply to server-side reads, and are set without
    ``snowpark.external_access_integration``."""
    if engine_options.use_udtf_ingestion:
        return []
    return [
        ENGINE_OPTION_PREFIX + name
        for name in ("packages", "imports", "artifact_repository", "secrets")
        if getattr(engine_options, name) is not None
    ]


def _split_requirements(value: str) -> List[str]:
    """Splits package requirements on the commas outside of brackets that are followed by a new
    requirement name, another comma or the end, so that ``a>=1,<2`` and ``b[x,y]`` stay whole."""
    parts = []
    depth = 0
    start = 0
    for i, c in enumerate(value):
        if c == "[":
            depth += 1
        elif c == "]":
            depth = max(depth - 1, 0)
        elif (
            c == "," and depth == 0 and re.match(r"\s*([A-Za-z0-9,]|$)", value[i + 1 :])
        ):
            parts.append(value[start:i])
            start = i + 1
    parts.append(value[start:])
    return [p.strip() for p in parts if p.strip()]


def _parse_list(
    key: str, value: Any, split: Optional[Callable[[str], List[str]]] = None
) -> List[str]:
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.startswith("["):
            parsed = json.loads(stripped)
        elif split is not None:
            parsed = split(stripped)
        else:
            parsed = [v.strip() for v in stripped.split(",") if v.strip()]
    elif isinstance(value, (list, tuple)):
        parsed = list(value)
    else:
        raise TypeError(
            f"Option '{key}' must be a list of strings or a comma-separated string, got {value!r}."
        )
    if not all(isinstance(v, str) for v in parsed):
        raise TypeError(f"Option '{key}' must be a list of strings, got {value!r}.")
    return parsed


def _parse_packages(key: str, value: Any) -> List[str]:
    return _parse_list(key, value, _split_requirements)


def _is_import_pair(value: Any) -> bool:
    return (
        isinstance(value, (list, tuple))
        and len(value) == 2
        and all(isinstance(v, str) for v in value)
    )


def _parse_imports(key: str, value: Any) -> List[Union[str, Tuple[str, str]]]:
    """Like a list of strings, but also accepts ``(path, import_path)`` pairs, as
    ``udtf.register`` does. JSON lists have them as 2-element lists."""
    if isinstance(value, str) and value.strip().startswith("["):
        value = json.loads(value)
    if isinstance(value, (list, tuple)):
        result = []
        for v in value:
            if _is_import_pair(v):
                result.append(tuple(v))
            elif isinstance(v, str):
                result.append(v)
            else:
                raise TypeError(
                    f"Option '{key}' must be a list of strings or (path, import_path) pairs, "
                    f"got {value!r}."
                )
        return result
    return _parse_list(key, value)


def _parse_non_empty_string(key: str, value: Any) -> str:
    if not isinstance(value, str):
        raise TypeError(f"Option '{key}' must be a string, got {value!r}.")
    if not value.strip():
        raise ValueError(f"Option '{key}' must not be empty.")
    return value


def _parse_dict(key: str, value: Any) -> Dict[str, str]:
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, Mapping) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in value.items()
    ):
        raise TypeError(
            f"Option '{key}' must be a dictionary of strings, got {value!r}."
        )
    return dict(value)


def _parse_bool(key: str, value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.strip().lower() in ("true", "false"):
        return value.strip().lower() == "true"
    raise TypeError(f"Option '{key}' must be a boolean, got {value!r}.")


def _parse_positive_int(key: str, value: Any) -> int:
    if isinstance(value, bool):
        raise TypeError(f"Option '{key}' must be an integer, got {value!r}.")
    if isinstance(value, (numbers.Real, decimal.Decimal)):
        try:
            integral = int(value) == value  # int() raises for NaN and infinity
        except (ValueError, OverflowError):
            integral = False
        if not integral:
            # int() would silently truncate fractions like 2.9
            raise ValueError(f"Option '{key}' must be an integer, got {value!r}.")
        result = int(value)
    else:
        try:
            result = int(value)
        except (TypeError, ValueError, OverflowError):
            raise TypeError(f"Option '{key}' must be an integer, got {value!r}.")
    if result <= 0:
        raise ValueError(f"Option '{key}' must be a positive integer, got {value!r}.")
    return result


_ENGINE_OPTION_PARSERS = {
    "external_access_integration": _parse_non_empty_string,
    "packages": _parse_packages,
    "imports": _parse_imports,
    "artifact_repository": lambda k, v: str(v),
    "secrets": _parse_dict,
    "max_workers": _parse_positive_int,
    "fetch_with_process": _parse_bool,
    "batch_size": _parse_positive_int,
}


def split_options(
    options: Mapping[str, Any]
) -> Tuple[CaseInsensitiveDict, EngineOptions]:
    """Splits reader options into the user options passed to the data source and the
    ``snowpark.``-prefixed options that configure ingestion."""
    user_options = CaseInsensitiveDict()
    engine_kwargs = {}
    for key, value in _iter_options(options):
        lower_key = key.lower()
        if lower_key.startswith(ENGINE_OPTION_PREFIX):
            name = lower_key[len(ENGINE_OPTION_PREFIX) :]
            if name not in _ENGINE_OPTION_PARSERS:
                raise ValueError(
                    f"Unknown option '{key}'. Options starting with '{ENGINE_OPTION_PREFIX}' are reserved "
                    f"for Snowpark. Supported options are "
                    f"{sorted(ENGINE_OPTION_PREFIX + n for n in _ENGINE_OPTION_PARSERS)}."
                )
            if value is not None:
                engine_kwargs[name] = _ENGINE_OPTION_PARSERS[name](key, value)
        else:
            user_options[key] = _to_option_string(value)
    engine_options = EngineOptions(**engine_kwargs)
    if engine_options.max_workers is None:
        engine_options.max_workers = os.cpu_count() or 1
    return user_options, engine_options


def _iter_options(options: Mapping[str, Any]) -> Iterator[Tuple[str, Any]]:
    for key, value in options.items():
        if not isinstance(key, str):
            raise TypeError(f"Option names must be strings, got {key!r}.")
        yield key.strip(), value

#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import importlib
import sys
from typing import Any


class _LazyClassMeta(type):
    _lazy_module: str
    _lazy_name: str

    def __instancecheck__(cls, obj: Any) -> bool:
        # An object cannot be an instance of a class whose module was never imported.
        module = sys.modules.get(cls._lazy_module)
        return module is not None and isinstance(obj, getattr(module, cls._lazy_name))

    def __call__(cls, *args: Any, **kwargs: Any) -> Any:
        module = importlib.import_module(cls._lazy_module)
        return getattr(module, cls._lazy_name)(*args, **kwargs)


def lazy_class(module: str, name: str) -> Any:
    """Returns a stand-in for ``module.name`` that supports ``isinstance`` checks and
    construction without importing ``module`` until it is constructed."""
    return _LazyClassMeta(name, (), {"_lazy_module": module, "_lazy_name": name})

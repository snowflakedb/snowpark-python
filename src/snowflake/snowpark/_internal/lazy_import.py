#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import importlib
import sys
from typing import Any


class _LazyClassMeta(type):
    _lazy_module: str
    _lazy_name: str

    def _resolve(cls) -> type:
        return getattr(importlib.import_module(cls._lazy_module), cls._lazy_name)

    def __instancecheck__(cls, obj: Any) -> bool:
        # No object can be an instance of a class whose module was never imported, so the
        # check must not import the module itself.
        if cls._lazy_module not in sys.modules:
            return False
        return isinstance(obj, cls._resolve())

    def __subclasscheck__(cls, subclass: type) -> bool:
        if cls._lazy_module not in sys.modules:
            return False
        return issubclass(subclass, cls._resolve())

    def __call__(cls, *args: Any, **kwargs: Any) -> Any:
        return cls._resolve()(*args, **kwargs)

    def __getattr__(cls, name: str) -> Any:
        return getattr(cls._resolve(), name)


def lazy_class(module: str, name: str) -> Any:
    """Returns a stand-in for ``module.name`` that defers importing ``module``.

    ``isinstance`` and ``issubclass`` checks against the stand-in return False until ``module``
    has been imported, and calling the stand-in or accessing its attributes imports ``module``
    and delegates to the real class. This keeps optional, heavy modules such as
    ``snowflake.snowpark.mock`` out of ``import snowflake.snowpark``.
    """
    return _LazyClassMeta(name, (), {"_lazy_module": module, "_lazy_name": name})

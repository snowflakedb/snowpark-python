#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import importlib
import sys
from typing import TYPE_CHECKING, Any


class _LazyClassMeta(type):
    _lazy_module: str
    _lazy_name: str

    def __instancecheck__(cls, obj: Any) -> bool:
        # An object cannot be an instance of a class whose module was never imported, or
        # is still being imported and has not defined the class yet.
        module = sys.modules.get(cls._lazy_module)
        real_class = getattr(module, cls._lazy_name, None)
        return real_class is not None and isinstance(obj, real_class)

    def __call__(cls, *args: Any, **kwargs: Any) -> Any:
        module = importlib.import_module(cls._lazy_module)
        return getattr(module, cls._lazy_name)(*args, **kwargs)


def lazy_class(module: str, name: str) -> Any:
    """Returns a stand-in for ``module.name`` that supports ``isinstance`` checks and
    construction without importing ``module`` until it is constructed."""
    return _LazyClassMeta(
        name,
        (),
        {"_lazy_module": module, "_lazy_name": name, "__module__": module},
    )


# Local testing is rarely used, and importing snowflake.snowpark.mock also imports pandas.
# Use this in place of importing the class so that live sessions never import it. Type
# checkers see the real class.
if TYPE_CHECKING:
    from snowflake.snowpark.mock._connection import MockServerConnection  # noqa: F401
else:
    MockServerConnection = lazy_class(
        "snowflake.snowpark.mock._connection", "MockServerConnection"
    )

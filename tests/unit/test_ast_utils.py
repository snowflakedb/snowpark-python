#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

from decimal import Decimal

import pytest

import snowflake.snowpark._internal.proto.generated.ast_pb2 as proto
from snowflake.snowpark._internal.ast.utils import (
    build_expr_from_python_val,
    build_sproc_apply,
)


@pytest.mark.parametrize(
    "value", [0, 1, -1, 3.141, "1234567", "12345678.9876543212345676543456"]
)
def test_decimal_encoding(value):
    v = Decimal(value)
    expr = proto.Expr()
    build_expr_from_python_val(expr, v)


def test_build_sproc_apply_named_args():
    # argument names can match the parameters of the AST builders
    names = ["args", "ast", "kwargs", "sproc_id", "statement_params"]
    named_args = {name: i for i, name in enumerate(names)}
    expr = proto.Expr()
    build_sproc_apply(expr, 7, {"QUERY_TAG": "tag"}, **named_args)
    apply_expr = expr.apply_expr
    assert apply_expr.fn.fn_ref.id == 7
    assert not apply_expr.pos_args
    assert {arg._1: arg._2.int64_val.v for arg in apply_expr.named_args} == named_args

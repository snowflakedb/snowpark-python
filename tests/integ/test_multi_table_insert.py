#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import pytest

from snowflake.snowpark import Row
from snowflake.snowpark._internal.utils import TempObjectType
from snowflake.snowpark.functions import col, lit
from tests.utils import Utils


@pytest.fixture(scope="module")
def df(session):
    return session.create_dataframe(
        [[1, 10], [2, 20], [3, 30], [4, 40]], schema=["a", "b"]
    )


@pytest.fixture
def tables(session):
    names = [Utils.random_name_for_temp_object(TempObjectType.TABLE) for _ in range(3)]
    for name in names:
        Utils.create_table(session, name, "a int, b int", is_temporary=True)
    yield names
    for name in names:
        Utils.drop_table(session, name)


def counts(result):
    assert len(result) == 1
    return list(result[0])


skip_local = pytest.mark.skipif(
    "config.getoption('local_testing_mode', default=False)",
    reason="multi-table insert is not supported in local testing",
)
skip_ast = pytest.mark.skipif(
    "config.getoption('enable_ast', default=False)",
    reason="multi-table insert doesn't support AST yet",
)


@skip_local
@skip_ast
def test_insert_all_unconditional(session, df, tables):
    t1, t2, _ = tables
    result = df.write.insert_all([t1, (t2, {"b": col("b") * 2, "a": lit(0)})])
    assert counts(result) == [4, 4]
    Utils.check_answer(
        session.table(t1).sort("a"), [Row(1, 10), Row(2, 20), Row(3, 30), Row(4, 40)]
    )
    Utils.check_answer(
        session.table(t2).sort("b"), [Row(0, 20), Row(0, 40), Row(0, 60), Row(0, 80)]
    )


@skip_local
@skip_ast
def test_insert_all_overwrite(session, df, tables):
    t1, t2, _ = tables
    df.write.insert_all([t1, t2])
    assert counts(df.filter(col("a") == 1).write.insert_all([t1], overwrite=True)) == [
        1
    ]
    Utils.check_answer(session.table(t1), [Row(1, 10)])
    # a table that is not a target is untouched
    assert session.table(t2).count() == 4


@skip_local
@skip_ast
def test_insert_all_conditional(session, df, tables):
    t1, t2, t3 = tables
    result = df.write.insert_all(
        [(col("a") > 1, t1), (col("a") > 2, [t1, (t2, {"a": col("a")})])],
        else_targets=t3,
    )
    assert counts(result) == [3 + 2, 2, 1]
    assert session.table(t1).count() == 5
    Utils.check_answer(session.table(t2).sort("a"), [Row(3, None), Row(4, None)])
    Utils.check_answer(session.table(t3), [Row(1, 10)])


@skip_local
@skip_ast
def test_insert_first(session, df, tables):
    t1, t2, t3 = tables
    result = df.write.insert_first(
        [(col("a") > 1, t1), (col("a") > 2, t2)], else_targets=[t3]
    )
    assert counts(result) == [3, 0, 1]
    assert session.table(t2).count() == 0

    result = df.write.insert_first(
        [(col("a") > 2, t2), (col("a") > 1, t1)], overwrite=True
    )
    assert counts(result) == [2, 1]
    Utils.check_answer(session.table(t1), [Row(2, 20)])
    Utils.check_answer(session.table(t2).sort("a"), [Row(3, 30), Row(4, 40)])
    # overwrite also truncates the else/unused tables only when they are targets
    assert session.table(t3).count() == 1


@skip_local
@skip_ast
def test_multi_table_insert_with_statement_params(session, df, tables):
    t1, _, _ = tables
    result = df.write.insert_all([t1], statement_params={"SF_PARTNER": "FAKE_PARTNER"})
    assert counts(result) == [4]


@skip_local
@skip_ast
def test_multi_table_insert_negative(session, df, tables):
    t1, t2, _ = tables
    with pytest.raises(TypeError, match="targets must be a list"):
        df.write.insert_all(t1)
    with pytest.raises(ValueError, match="must not be empty"):
        df.write.insert_all([])
    with pytest.raises(TypeError, match="Each target"):
        df.write.insert_all([1])
    with pytest.raises(ValueError, match="all have a condition"):
        df.write.insert_all([t1, (col("a") > 1, t2)])
    with pytest.raises(ValueError, match="requires conditional"):
        df.write.insert_all([t1], else_targets=t2)
    with pytest.raises(ValueError, match="requires a condition"):
        df.write.insert_first([t1])
    with pytest.raises(ValueError, match="must not be empty"):
        df.write.insert_all([(t1, {})])
    with pytest.raises(ValueError, match="must not be empty"):
        df.write.insert_all([(col("a") > 1, [])])


@skip_local
def test_multi_table_insert_not_supported_with_ast(session, df, tables):
    original = session.ast_enabled
    session.ast_enabled = True
    try:
        with pytest.raises(NotImplementedError, match="AST"):
            df.write.insert_all([tables[0]])
        with pytest.raises(NotImplementedError, match="AST"):
            df.write.insert_first([(col("a") > 1, tables[0])])
    finally:
        session.ast_enabled = original


@pytest.mark.skipif(
    "not config.getoption('local_testing_mode', default=False)",
    reason="local testing only",
)
def test_multi_table_insert_not_supported_in_local_testing(session):
    df = session.create_dataframe([[1, 10]], schema=["a", "b"])
    with pytest.raises(NotImplementedError):
        df.write.insert_all(["t1"])
    with pytest.raises(NotImplementedError):
        df.write.insert_first([(col("a") > 0, "t1")])

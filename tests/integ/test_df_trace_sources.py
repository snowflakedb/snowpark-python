#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

"""DataFrame trace of the sources of a dataframe: tables, SQL, created dataframes and readers.

Each test builds a dataframe whose action fails on the server, typically with a final ``select``
of a missing column, and checks the debug output of the error: the lineage trace, the SQL error
to Python source mapping and the missing or existing object context. ``src`` gives the expected
entry of a call from the source of the test, so every position is checked exactly.
"""

from types import SimpleNamespace

import pytest

from snowflake.snowpark.exceptions import SnowparkSQLException
from snowflake.snowpark.functions import lit, parse_json, seq4
from snowflake.snowpark.types import IntegerType, StringType, StructField, StructType
from tests.integ.df_trace_utils import (
    BASE,
    FAIL,
    assert_debug_output,
    base,
    debug_output,
    fail,
    mapped_source_locations,
    src,
)

pytestmark = [
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="SnowparkSQLException is not raised in local testing mode",
        run=False,
    ),
]


_csv_schema = StructType(
    [StructField("ID", IntegerType()), StructField("NAME", StringType())]
)


def test_source_context_parser_ignores_snippet_headers():
    text = (
        '\nDataFrame operation that produced the failing SQL:\n  File "first.py", line 12\n'
        '    assert "line 999" not in debug_context\n'
        '    assert "--- Additional Debug Information ---" in message\n'
        "\n    DataFrame operation that produced the failing SQL:\n"
        '      File "snippet.py", line 999\n'
        '\n  File "second.py", lines 20-23\n'
        '    df.select(\n        "bad"\n    )\n'
        '  File "unavailable.py", line 30\n'
    )
    assert mapped_source_locations(text) == [
        ("first.py", 12, 12),
        ("second.py", 20, 23),
        ("unavailable.py", 30, 30),
    ]
    output = debug_output(SimpleNamespace(value=SimpleNamespace(debug_context=text)))
    assert output.mapped == [
        "first.py: line 12",
        "second.py: lines 20-23",
        "unavailable.py: line 30",
    ]
    assert output.lineage == ""
    assert output.missing_object is None
    assert output.existing_object is None


@pytest.mark.parametrize("mapped", [False, True])
@pytest.mark.parametrize("source_first", [False, True])
def test_source_context_parser_preserves_other_sections(mapped, source_first):
    lineage = (
        "Trace of the most recent dataframe operations associated with the error "
        '(total 1):\n\ntrace.py|7:0-7:9: df.bad()\n  File "not_mapped.py", line 999'
    )
    sections = [
        lineage,
        "Missing object 'MISSING' corresponds to Python source at missing.py: line 8.",
        "Object 'EXISTING' has an earlier recorded reference at existing.py: line 9.\n"
        "Recorded calls may be lazy or unsuccessful.",
    ]
    if mapped:
        source = 'DataFrame operation that produced the failing SQL:\n  File "mapped.py", line 10\n    df.bad()'
        sections.insert(0 if source_first else len(sections), source)
    text = "\n\n" + "\n\n".join(sections)
    output = debug_output(SimpleNamespace(value=SimpleNamespace(debug_context=text)))
    assert output.lineage == lineage
    assert output.mapped == (["mapped.py: line 10"] if mapped else [])
    assert output.missing_object == ("MISSING", "missing.py: line 8")
    assert output.existing_object == ("EXISTING", "existing.py: line 9")
    assert mapped_source_locations(text) == ([("mapped.py", 10, 10)] if mapped else [])


def test_source_context_parser_requires_header():
    assert mapped_source_locations('  File "not_mapped.py", line 12\n') == []
    assert (
        mapped_source_locations(
            '    DataFrame operation that produced the failing SQL:\n      File "not_mapped.py", line 12\n'
        )
        == []
    )


@pytest.mark.parametrize("pipeline", [False, True])
def test_pandas_conversion_error_sources(session, trace_settings, pipeline):
    pd = pytest.importorskip("modin.pandas")
    import snowflake.snowpark.modin.plugin  # noqa: F401
    from modin.config import AutoSwitchBackend

    auto_switch = AutoSwitchBackend.get()
    try:
        AutoSwitchBackend.disable()
        pandas_frame = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
        dataframe = pandas_frame.to_snowpark(index=False)
        if pipeline:
            dataframe = dataframe.select('"a"', '"b"')
            dataframe = dataframe.filter('"a" > 0')
        with pytest.raises(SnowparkSQLException) as error:
            dataframe.select("nonexistent_col").collect()
        message = str(error.value)
        assert __file__ in [
            filename for filename, _, _ in mapped_source_locations(message)
        ]
        assert "logger_decorator.py" not in message
        assert "/snowflake/snowpark/modin/" not in message
        # Builder-time wrong-line attribution is a separate issue from frame filtering.
    finally:
        AutoSwitchBackend.put(auto_switch)


def test_table(session, trace_settings, df_trace_table):
    df = fail(session.table(df_trace_table))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex, trace=[FAIL, src("session.table(df_trace_table)")], mapped=mapped
    )


def test_read_table(session, trace_settings, df_trace_table):
    df = fail(session.read.table(df_trace_table))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex, trace=[FAIL, src("session.read.table(df_trace_table)")], mapped=mapped
    )


def test_sql_select(session, trace_settings):
    df = fail(session.sql("select 1 as id"))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex, trace=[FAIL, src('session.sql("select 1 as id")')], mapped=mapped
    )


def test_sql_with_params(session, trace_settings):
    df = fail(session.sql("select ? as id", params=[1]))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex,
        trace=[FAIL, src('session.sql("select ? as id", params=[1])')],
        mapped=mapped,
    )


def test_sql_non_select(session, trace_settings):
    df = fail(session.sql("show parameters like 'TIMEZONE'"))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex,
        trace=[FAIL, src("session.sql(\"show parameters like 'TIMEZONE'\")")],
        mapped=mapped,
    )


def test_create_dataframe(session, trace_settings):
    df = fail(base(session))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(ex, trace=[FAIL, BASE], mapped=mapped)


def test_create_dataframe_large(session, trace_settings):
    df = fail(
        session.create_dataframe(
            [(i, str(i)) for i in range(20000)], schema=["ID", "NAME"]
        )
    )
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex, trace=[FAIL, src("session.create_dataframe...")], mapped=mapped
    )


def test_create_dataframe_dicts_and_createDataFrame(session, trace_settings):
    df = fail(session.createDataFrame([{"ID": 1, "NAME": "a"}]))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex,
        trace=[FAIL, src('session.createDataFrame([{"ID": 1, "NAME": "a"}])')],
        mapped=mapped,
    )


def test_range(session, trace_settings):
    df = fail(session.range(5))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(ex, trace=[FAIL, src("session.range(5)")], mapped=mapped)


def test_generator(session, trace_settings):
    df = fail(session.generator(seq4().alias("A"), rowcount=3))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex,
        trace=[FAIL, src('session.generator(seq4().alias("A"), rowcount=3)')],
        mapped=mapped,
    )


def test_table_function(session, trace_settings):
    df = fail(session.table_function("split_to_table", lit("a b"), lit(" ")))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex,
        trace=[
            FAIL,
            src('session.table_function("split_to_table", lit("a b"), lit(" "))'),
        ],
        mapped=mapped,
    )


def test_flatten(session, trace_settings):
    df = fail(session.flatten(parse_json(lit("[1,2]"))))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex,
        trace=[FAIL, src('session.flatten(parse_json(lit("[1,2]")))')],
        mapped=mapped,
    )


def test_read_csv(session, trace_settings, temp_stage):
    df = fail(session.read.schema(_csv_schema).csv(f"@{temp_stage}/a.csv"))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex,
        trace=[
            FAIL,
            src('session.read.schema(_csv_schema).csv(f"@{temp_stage}/a.csv")'),
        ],
        mapped=mapped,
    )


def test_read_json_options(session, trace_settings, temp_stage):
    df = fail(
        session.read.option("strip_outer_array", True)
        .schema(_csv_schema)
        .json(f"@{temp_stage}/a.json")
    )
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex,
        trace=[
            FAIL,
            src(
                'session.read.option("strip_outer_array", True).schema(_csv_schema) .json...'
            ),
        ],
        mapped=mapped,
    )


def test_read_parquet(session, trace_settings, temp_stage):
    df = fail(session.read.schema(_csv_schema).parquet(f"@{temp_stage}/a.parquet"))
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex,
        trace=[
            FAIL,
            src('session.read.schema(_csv_schema).parquet(f"@{temp_stage}/a.parquet")'),
        ],
        mapped=mapped,
    )


def test_read_format_load_options(session, trace_settings, temp_stage):
    df = fail(
        session.read.format("csv")
        .options({"field_delimiter": ","})
        .schema(_csv_schema)
        .load(f"@{temp_stage}/a.csv")
    )
    with pytest.raises(SnowparkSQLException) as ex:
        df.collect()
    mapped = [FAIL]
    assert_debug_output(
        ex,
        trace=[
            FAIL,
            src(
                'session.read.format("csv") .options({"field_delimiter": ","}) .schema(_csv_schema) .load...'
            ),
        ],
        mapped=mapped,
    )

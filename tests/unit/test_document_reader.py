#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import json
from unittest import mock

import pytest

from snowflake.snowpark._internal.analyzer.datatype_mapper import str_to_sql
import snowflake.snowpark._internal.document_extract_proc as proc
from snowflake.snowpark._internal.document_reader import (
    _CALL_BUDGETS,
    _EXTRACTION_MODELS,
    _FALLBACK_EXTRACTION_MODEL,
    _PREFERRED_EXTRACTION_MODEL,
    access,
    build_ai_complete_call,
    cast_extracted_field,
    details_answer,
    extract_with_split_procedure,
    listed_stage,
    merge_extract_error,
    output_columns,
    processed_names,
    prompt_model,
    quote_stage_path,
    relative_prefix,
    usage_columns,
    usage_comment,
)
from snowflake.snowpark._internal.document_reader_options import (
    TOKEN_COLUMNS,
    TOKEN_USAGE_FIELDS,
    DocumentReaderOptions,
    ExtractionSpec,
)
from snowflake.snowpark.exceptions import SnowparkDataframeReaderException
from snowflake.snowpark.functions import col, lit
from snowflake.snowpark.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
)
from snowflake.snowpark.version import VERSION

# _CALL_BUDGETS -- the fixed output-token budgets the split procedure runs
# claude-sonnet-5-5 with.
# ---------------------------------------------------------------------------


class TestCallBudgets:
    def test_the_extraction_model_is_claude_sonnet_5_5(self):
        assert _PREFERRED_EXTRACTION_MODEL == "claude-sonnet-5-5"
        assert _FALLBACK_EXTRACTION_MODEL == "claude-opus-5"

    def test_schema_reads_fall_back_to_claude_opus_5(self):
        assert _EXTRACTION_MODELS == ["claude-sonnet-5-5", "claude-opus-5"]

    def test_budgets(self):
        assert _CALL_BUDGETS == {
            "first": {"target": 80000, "max_tokens": 128000},
            "range": {"target": 120000, "max_tokens": 128000},
            "large_range": {"target": 80000, "max_tokens": 128000},
            "merge_target": 60000,
            "plan_first": {"range_target": 60000, "max_tokens": 64000},
        }


# ---------------------------------------------------------------------------
# cast_extracted_field -- an extracted field's declared JSON-Schema type (if any)
# decides whether the output column is cast, and to what, plus whether there's a
# mismatch condition worth surfacing as an error. No live session is needed:
# cast()/try_cast() build an expression tree in pure Python, so the resulting
# Column can be inspected directly.
# ---------------------------------------------------------------------------


def _spec(field_types: dict) -> ExtractionSpec:
    fields = list(field_types)
    return ExtractionSpec(
        fields=fields,
        field_columns=[f.upper() for f in fields],
        ai_extract_format=None,
        ai_complete_format=None,
        field_types=field_types,
    )


class TestCastExtractedField:
    def test_no_declared_type_returns_the_raw_value_unchanged_with_no_mismatch(self):
        # Natural-language response_format, or a JSON-Schema array/object field:
        # ExtractionSpec.field_types already resolves these to None. No cast is
        # applied at all -- the caller gets back the exact same Column, i.e. the
        # raw VARIANT/ARRAY/OBJECT AI_EXTRACT/AI_COMPLETE returned -- and there's
        # no declared contract to violate, so no mismatch signal either.
        value = col("RESPONSE")["line_items"]
        spec = _spec({"line_items": None})
        result, mismatch = cast_extracted_field(value, "line_items", spec)
        assert result is value
        assert mismatch is None

    def test_declared_string_type_is_a_plain_cast_with_no_mismatch(self):
        # CAST(variant AS VARCHAR) is always defined -- no need for TRY_CAST's
        # NULL-on-failure fallback for a type that can't fail to convert, so
        # there's nothing to detect a mismatch for either.
        value = col("RESPONSE")["name"]
        spec = _spec({"name": StringType()})
        result, mismatch = cast_extracted_field(value, "name", spec)
        expr = result._expression
        assert type(expr).__name__ == "Cast"
        assert expr.try_ is False
        assert expr.to == StringType()
        assert mismatch is None

    def test_declared_numeric_type_is_try_cast_via_string_intermediate(self):
        # TRY_CAST has no VARIANT-source overload (confirmed live against a real
        # account: "Function TRY_CAST cannot be used with arguments of types
        # VARIANT and FLOAT") -- the value must go through CAST(... AS VARCHAR)
        # first. TRY_CAST (not CAST) at the outer layer so a value that doesn't
        # actually match its declared type degrades to NULL instead of aborting
        # the whole read -- the returned mismatch Column is what keeps that
        # degradation from being silent.
        value = col("RESPONSE")["amount"]
        spec = _spec({"amount": DoubleType()})
        result, mismatch = cast_extracted_field(value, "amount", spec)
        outer = result._expression
        assert type(outer).__name__ == "Cast"
        assert outer.try_ is True
        assert outer.to == DoubleType()
        inner = outer.child
        assert type(inner).__name__ == "Cast"
        assert inner.try_ is False
        assert inner.to == StringType()
        assert mismatch is not None

    def test_declared_boolean_type_is_also_try_cast_via_string(self):
        value = col("RESPONSE")["is_paid"]
        spec = _spec({"is_paid": BooleanType()})
        result, mismatch = cast_extracted_field(value, "is_paid", spec)
        outer = result._expression
        assert outer.try_ is True
        assert outer.to == BooleanType()
        assert outer.child.to == StringType()
        assert mismatch is not None


# ---------------------------------------------------------------------------
# merge_extract_error -- folds any field-level type mismatch into the same error
# column AI_EXTRACT/AI_COMPLETE's own in-band error already populates, so a
# mismatch is visible under PERMISSIVE and aborts under FAILFAST like any other
# extraction failure, instead of silently degrading to NULL with no trace.
# ---------------------------------------------------------------------------


class TestMergeExtractError:
    def test_no_mismatch_columns_falls_back_to_the_native_error_untouched(self):
        # Every field either has no declared type or is StringType -- the common
        # case for existing schemas -- so there's nothing to merge in, and the
        # native AI_EXTRACT/AI_COMPLETE error passes through exactly as before.
        native_error = col("EXTRACTED")["error"]
        result = merge_extract_error(native_error, ["NAME"], [None])
        assert type(result._expression).__name__ == "Cast"
        assert result._expression.to == StringType()

    def test_declared_mismatch_columns_are_folded_into_the_error(self):
        # At least one field has a declared scalar type, so there's a real
        # mismatch condition to check -- the result must depend on more than
        # just the native error column now (a plain Cast wouldn't).
        native_error = col("EXTRACTED")["error"]
        mismatch = lit(True)
        result = merge_extract_error(native_error, ["AMOUNT"], [mismatch])
        assert type(result._expression).__name__ != "Cast"


# ---------------------------------------------------------------------------
# prompt_model -- a prompt read checks once per session whether AI_COMPLETE knows
# the preferred model, and uses the fallback when it reports it unknown.
# ---------------------------------------------------------------------------


class _CheckSession:
    def __init__(self, error=None) -> None:
        self.error = error
        self.checks = 0

    def sql(self, query, params=None):
        self.checks += 1
        assert params == [_PREFERRED_EXTRACTION_MODEL]
        result = mock.Mock()
        result.collect.side_effect = self.error
        return result


class TestPromptModel:
    def test_known_preferred_model_is_used_and_checked_once(self):
        session = _CheckSession()
        assert prompt_model(session) == _PREFERRED_EXTRACTION_MODEL
        assert prompt_model(session) == _PREFERRED_EXTRACTION_MODEL
        assert session.checks == 1

    def test_unknown_preferred_model_uses_the_fallback(self):
        session = _CheckSession(
            Exception('remote service error: 400 unknown model "claude-sonnet-5-5"')
        )
        assert prompt_model(session) == _FALLBACK_EXTRACTION_MODEL
        assert prompt_model(session) == _FALLBACK_EXTRACTION_MODEL
        assert session.checks == 1

    def test_other_failure_keeps_the_preferred_model_and_checks_again(self):
        session = _CheckSession(Exception("429 too many requests"))
        assert prompt_model(session) == _PREFERRED_EXTRACTION_MODEL
        assert prompt_model(session) == _PREFERRED_EXTRACTION_MODEL
        assert session.checks == 2


# ---------------------------------------------------------------------------
# build_ai_complete_call -- a prompt-only read sends no response_format.
# ---------------------------------------------------------------------------


class TestBuildAiCompleteCall:
    def test_prompt_only_uses_claude_sonnet_5_5_and_omits_response_format(self):
        options = DocumentReaderOptions(parse_mode="none", prompt="Summarize this.")
        input_col = col("SOURCE_FILE")
        with mock.patch(
            "snowflake.snowpark._internal.document_reader.ai_complete"
        ) as mock_ai_complete:
            build_ai_complete_call(input_col, options)

        mock_ai_complete.assert_called_once()
        args, kwargs = mock_ai_complete.call_args
        assert args[0] == "claude-sonnet-5-5"
        assert args[1] == "Summarize this."
        assert kwargs["file"] is input_col
        assert kwargs["model_parameters"] == {"max_tokens": 128000}
        assert kwargs["response_format"] is None
        assert kwargs["show_details"] is True
        assert kwargs["return_error_details"] is True

    def test_schema_present_still_sends_the_fixed_model_and_parameters(self):
        options = DocumentReaderOptions(
            parse_mode="none",
            extraction=ExtractionSpec.from_response_format({"name": "What is it?"}),
        )
        input_col = col("SOURCE_FILE")
        with mock.patch(
            "snowflake.snowpark._internal.document_reader.ai_complete"
        ) as mock_ai_complete:
            build_ai_complete_call(input_col, options)

        args, kwargs = mock_ai_complete.call_args
        assert args[0] == "claude-sonnet-5-5"
        assert kwargs["model_parameters"] == {"max_tokens": 128000}
        assert kwargs["response_format"] == options.extraction.ai_complete_format
        assert kwargs["show_details"] is True

    @pytest.mark.parametrize("parse_mode", ["none", "layout"])
    def test_token_usage_off_sends_no_show_details(self, parse_mode):
        # Off means the call AI_COMPLETE got before the token columns existed.
        options = DocumentReaderOptions(
            parse_mode=parse_mode, prompt="Summarize this.", token_usage=False
        )
        with mock.patch(
            "snowflake.snowpark._internal.document_reader.ai_complete"
        ) as mock_ai_complete:
            build_ai_complete_call(col("SOURCE_FILE"), options)

        _, kwargs = mock_ai_complete.call_args
        assert kwargs["show_details"] is None
        assert kwargs["return_error_details"] is True


# ---------------------------------------------------------------------------
# details_answer / usage_columns -- where the answer and the token counts sit in an
# AI_COMPLETE(..., show_details => TRUE) value.
# ---------------------------------------------------------------------------


def _path(column):
    """The subfield path of ``column``: col("V")["a"][0]["b"] -> ["a", 0, "b"]."""
    path, expr = [], column._expression
    while hasattr(expr, "field"):
        path.insert(0, expr.field)
        expr = expr.expr
    return path


class TestDetailsAnswer:
    def test_a_text_answer_is_the_first_choice(self):
        assert _path(details_answer(col("V"), structured=False)) == [
            "choices",
            0,
            "messages",
        ]

    def test_a_structured_answer_is_the_first_structured_output(self):
        # With a response_format, show_details puts the object in structured_output.
        assert _path(details_answer(col("V"), structured=True)) == [
            "structured_output",
            0,
            "raw_message",
        ]

    def test_the_token_columns_read_the_usage_fields(self):
        # INPUT_TOKENS / OUTPUT_TOKENS from AI_COMPLETE's prompt_tokens / completion_tokens.
        columns = usage_columns(col("V")["usage"])
        assert [type(c._expression).__name__ for c in columns] == ["Cast"] * 2
        assert [c._expression.to for c in columns] == [LongType()] * 2
        fields = [c._expression.child.field for c in columns]
        assert fields == ["prompt_tokens", "completion_tokens"]

    def test_the_procedure_returns_the_same_columns_in_the_same_order(self):
        # The procedure is a standalone file, so it keeps its own copy of the names.
        assert list(proc.USAGE_COLUMNS) == TOKEN_COLUMNS
        assert list(proc.USAGE_FIELDS) == [TOKEN_USAGE_FIELDS[c] for c in TOKEN_COLUMNS]


# ---------------------------------------------------------------------------
# output_columns -- a prompt-only read (complete_enabled but not extract_enabled)
# has no schema fields to list, so RESPONSE is the one AI_COMPLETE output column
# instead.
# ---------------------------------------------------------------------------


class TestOutputColumnsForPromptOnly:
    def test_prompt_only_outputs_source_file_response_tokens_and_corrupt_record(self):
        options = DocumentReaderOptions(parse_mode="none", prompt="Summarize this.")
        assert output_columns(options) == [
            "SOURCE_FILE",
            "RESPONSE",
            "INPUT_TOKENS",
            "OUTPUT_TOKENS",
            '"_document_error"',
        ]


# ---------------------------------------------------------------------------
# output_columns -- every AI_COMPLETE read returns its token usage after its answer
# columns; a parse-only read (billed per page) and an AI_EXTRACT read (which reports
# no usage) have none.
# ---------------------------------------------------------------------------


class TestOutputColumnsTokens:
    _TOKENS = ["INPUT_TOKENS", "OUTPUT_TOKENS"]

    def test_a_schema_read_has_the_tokens_after_its_scores(self):
        options = DocumentReaderOptions(
            parse_mode="none",
            extraction=ExtractionSpec.from_response_format({"name": "What is it?"}),
        )
        assert output_columns(options) == [
            "SOURCE_FILE",
            "NAME",
            "EXTRACTION_SCORES",
            *self._TOKENS,
            '"_document_error"',
        ]

    def test_a_parse_only_read_has_no_tokens(self):
        columns = output_columns(DocumentReaderOptions())
        assert not set(self._TOKENS) & set(columns)

    def test_an_ai_extract_read_has_no_tokens(self):
        options = DocumentReaderOptions(
            parse_mode="none",
            extraction=ExtractionSpec.from_response_format({"name": "What is it?"}),
            extraction_engine="ai_extract",
        )
        assert not set(self._TOKENS) & set(output_columns(options))

    def test_token_usage_off_gives_the_columns_of_before(self):
        schema = ExtractionSpec.from_response_format({"name": "What is it?"})
        assert output_columns(
            DocumentReaderOptions(
                parse_mode="none", extraction=schema, token_usage=False
            )
        ) == ["SOURCE_FILE", "NAME", "EXTRACTION_SCORES", '"_document_error"']
        assert output_columns(
            DocumentReaderOptions(parse_mode="none", prompt="Sum.", token_usage=False)
        ) == ["SOURCE_FILE", "RESPONSE", '"_document_error"']


# ---------------------------------------------------------------------------
# output_columns -- IMAGES is returned only by a parse-only read that asked for
# extract_images.
# ---------------------------------------------------------------------------


class TestOutputColumnsImages:
    def test_images_follow_the_content_when_extract_images_is_on(self):
        options = DocumentReaderOptions(extract_images=True)
        assert output_columns(options) == [
            "SOURCE_FILE",
            "TOTAL_PAGES",
            "CONTENT",
            "IMAGES",
            '"_document_error"',
        ]

    def test_page_rows_list_images_after_the_content(self):
        options = DocumentReaderOptions(extract_images=True, row_boundary="page")
        assert output_columns(options)[:5] == [
            "SOURCE_FILE",
            "PAGE_INDEX",
            "TOTAL_PAGES",
            "CONTENT",
            "IMAGES",
        ]

    def test_no_images_column_by_default(self):
        assert "IMAGES" not in output_columns(DocumentReaderOptions())

    def test_no_images_column_without_parsing(self):
        options = DocumentReaderOptions(parse_mode="none", prompt="Summarize.")
        assert "IMAGES" not in output_columns(options)


# ---------------------------------------------------------------------------
# output_columns -- a schema read through the extraction procedure returns the
# confidence scores after the field columns; prompt-only and parse-only reads
# have no fields to score.
# ---------------------------------------------------------------------------


class TestOutputColumnsScores:
    @staticmethod
    def _schema_options(**kwargs):
        return DocumentReaderOptions(
            parse_mode="none",
            extraction=ExtractionSpec.from_response_format({"name": "What is it?"}),
            **kwargs,
        )

    def test_a_schema_read_has_extraction_scores_after_the_fields(self):
        columns = output_columns(self._schema_options())
        assert columns.count("EXTRACTION_SCORES") == 1
        assert columns[columns.index("NAME") + 1] == "EXTRACTION_SCORES"
        assert columns[-1] == '"_document_error"'

    def test_a_prompt_only_read_has_no_scores(self):
        options = DocumentReaderOptions(parse_mode="none", prompt="Summarize.")
        assert "EXTRACTION_SCORES" not in output_columns(options)

    def test_a_parse_only_read_has_no_scores(self):
        assert "EXTRACTION_SCORES" not in output_columns(DocumentReaderOptions())

    def test_an_ai_extract_read_keeps_its_scores_column(self):
        options = self._schema_options(extraction_engine="ai_extract")
        assert output_columns(options).count("EXTRACTION_SCORES") == 1

    def test_a_parsed_ai_complete_schema_read_has_no_scores(self):
        options = DocumentReaderOptions(
            parse_mode="layout",
            extraction=ExtractionSpec.from_response_format({"name": "What is it?"}),
        )
        assert "EXTRACTION_SCORES" not in output_columns(options)


# ---------------------------------------------------------------------------
# quote_stage_path -- LIST gets the path as one escaped string literal, so nothing in
# it can add a clause (a PATTERN, another statement) to the statement.
# ---------------------------------------------------------------------------


class TestQuoteStagePath:
    @pytest.mark.parametrize(
        "path, expected",
        [
            ("@stage/docs/", "'@stage/docs/'"),
            ("@db.sch.stage/a b/", "'@db.sch.stage/a b/'"),
            ("@s/it's/", "'@s/it''s/'"),
            ("@s/a\\b/", "'@s/a\\\\b/'"),
            ("@s/x; DROP TABLE t", "'@s/x; DROP TABLE t'"),
            ("@s/x -- c", "'@s/x -- c'"),
            ("@s/x' PATTERN='.*", "'@s/x'' PATTERN=''.*'"),
            ("@s/a\nb", "'@s/a\\nb'"),
            ("@s/a'b", "'@s/a''b'"),
            ("@s/a\\'b", "'@s/a\\\\''b'"),
        ],
    )
    def test_quotes_and_escapes(self, path, expected):
        assert quote_stage_path(path) == expected

    def test_matches_str_to_sql(self):
        for path in (
            "@s/it's/",
            "@s/a\\b/",
            "@s/a\nb",
            "@s/a\\'b",
            "@s/x' PATTERN='.*",
        ):
            assert quote_stage_path(path) == str_to_sql(path)


# ---------------------------------------------------------------------------
# usage_comment -- a trailing SQL comment identifying a documents() read's entry
# query in QUERY_HISTORY. Enum-like values only (read_type, version); never the
# path, prompt or schema, which would leak user data into QUERY_HISTORY.
# ---------------------------------------------------------------------------

_VERSION_STRING = ".".join(str(part) for part in VERSION if part is not None)


class TestUsageComment:
    def test_is_a_trailing_comment_with_read_type_and_version(self):
        options = DocumentReaderOptions()
        assert usage_comment(options) == (
            "/* Snowpark:DataFrameReader.documents read_type=parse "
            f"version={_VERSION_STRING} */"
        )

    def test_prompt_read_reports_read_type_prompt(self):
        options = DocumentReaderOptions(parse_mode="none", prompt="Summarize this.")
        assert usage_comment(options) == (
            "/* Snowpark:DataFrameReader.documents read_type=prompt "
            f"version={_VERSION_STRING} */"
        )

    def test_schema_read_reports_read_type_schema(self):
        options = DocumentReaderOptions(
            parse_mode="none",
            extraction=ExtractionSpec.from_response_format({"name": "What is it?"}),
        )
        assert usage_comment(options) == (
            "/* Snowpark:DataFrameReader.documents read_type=schema "
            f"version={_VERSION_STRING} */"
        )

    def test_prompt_text_never_appears_in_the_comment(self):
        options = DocumentReaderOptions(
            parse_mode="none", prompt="Summarize this. Secret account: 12345."
        )
        comment = usage_comment(options)
        assert "Secret" not in comment and "12345" not in comment

    def test_schema_contents_never_appear_in_the_comment(self):
        options = DocumentReaderOptions(
            parse_mode="none",
            extraction=ExtractionSpec.from_response_format(
                {"ssn": "What is the social security number?"}
            ),
        )
        comment = usage_comment(options)
        assert "ssn" not in comment and "social security" not in comment


# ---------------------------------------------------------------------------
# access -- the LIST entry query carries a trailing usage_comment and no other
# change, so QUERY_HISTORY can be grouped by read_type without the path or
# prompt leaking into it.
# ---------------------------------------------------------------------------


class TestAccessUsageComment:
    def test_list_statement_ends_with_the_usage_comment(self):
        session = mock.MagicMock()
        options = DocumentReaderOptions()
        access(session, "@stage/docs/", options)
        query = session.sql.call_args[0][0]
        assert query == f"LIST '@stage/docs/' {usage_comment(options)}"

    def test_comment_does_not_repeat_the_path(self):
        session = mock.MagicMock()
        options = DocumentReaderOptions()
        access(session, "@stage/secret_docs/", options)
        query = session.sql.call_args[0][0]
        # The path appears exactly once, inside the LIST clause -- not duplicated
        # into the trailing comment.
        assert query.count("secret_docs") == 1


def _literal_values(column) -> list:
    """Every literal in ``column``'s expression tree, in no particular order."""
    from snowflake.snowpark._internal.analyzer.expression import Literal

    found, pending = [], [column._expression]
    while pending:
        expression = pending.pop()
        if isinstance(expression, Literal):
            found.append(expression.value)
        pending.extend(expression.children or [])
    return found


class TestAccessExternalStage:
    """LIST names a file of an external stage by its full URL, so access() cuts the
    stage's URL off the listed name instead of the stage's own name."""

    @staticmethod
    def _session(url):
        session = mock.MagicMock()
        value = json.dumps([url]) if url is not None else ""
        session.sql.return_value.collect.return_value = [
            {
                "parent_property": "STAGE_LOCATION",
                "property": "URL",
                "property_value": value,
            }
        ]
        return session

    @staticmethod
    def _stage_path(session, path):
        """The stage-path column access() selects from LIST for ``path``."""
        access(session, path, DocumentReaderOptions())
        return session.sql.return_value.select.call_args[0][1]

    def test_external_stage_cuts_the_url(self):
        url = "s3://bucket/pre/"
        session = self._session(url)
        literals = _literal_values(self._stage_path(session, "@DB.SCH.EXT/sub/"))
        assert session.sql.call_args_list[0] == mock.call("DESC STAGE DB.SCH.EXT")
        # The URL is matched, and the relative path starts just after it.
        assert url in literals and len(url) + 1 in literals
        assert "@DB.SCH.EXT/" in literals

    def test_upper_case_scheme_is_matched_as_list_names_it(self):
        literals = _literal_values(
            self._stage_path(self._session("S3://bucket/pre/"), "@ext/")
        )
        assert "s3://bucket/pre/" in literals

    def test_internal_stage_cuts_the_stage_name(self):
        literals = _literal_values(self._stage_path(self._session(None), "@mystage/"))
        assert literals.count(len("mystage/") + 1) == 1 and len(literals) == 2

    def test_user_stage_is_not_described(self):
        session = self._session("s3://bucket/pre/")
        self._stage_path(session, "@~/docs/")
        assert not any(
            str(c.args[0]).startswith("DESC") for c in session.sql.call_args_list
        )

    def test_the_switch_off_names_files_by_the_stage_name(self):
        # PYTHON_SNOWPARK_DOCUMENTS_EXTERNAL_STAGES off: the stage is not described,
        # and the path is cut as for an internal stage, as before.
        session = self._session("s3://bucket/pre/")
        access(session, "@ext/", DocumentReaderOptions(external_stages=False))
        stage_path = session.sql.return_value.select.call_args[0][1]
        assert not any(
            str(c.args[0]).startswith("DESC") for c in session.sql.call_args_list
        )
        literals = _literal_values(stage_path)
        assert literals.count(len("ext/") + 1) == 1 and len(literals) == 2
        assert listed_stage(session, "@ext/x.pdf", external_stages=False) == (
            "@ext",
            len("ext/"),
            None,
        )

    def test_listed_stage(self):
        assert listed_stage(self._session("s3://b/p/"), "@ext/x.pdf") == (
            "@ext",
            len("ext/"),
            "s3://b/p/",
        )
        assert listed_stage(self._session(None), "@ext/x.pdf") == (
            "@ext",
            len("ext/"),
            None,
        )


# ---------------------------------------------------------------------------
# extract_with_split_procedure -- the CALL entry query carries the same trailing
# usage_comment as access(), for the one other read shape (schema extraction
# through the split procedure) that issues its own entry query.
# ---------------------------------------------------------------------------


class TestExtractWithSplitProcedureUsageComment:
    def test_call_statement_ends_with_the_usage_comment(self):
        session = mock.MagicMock()
        session.get_session_stage.return_value = "@~/session_stage"
        options = DocumentReaderOptions(
            parse_mode="none",
            extraction=ExtractionSpec.from_response_format({"name": "What is it?"}),
        )
        with mock.patch(
            "snowflake.snowpark._internal.document_reader.register_extract_proc",
            return_value="MY_PROC",
        ):
            extract_with_split_procedure(session, "@stage/invoices/", options)
        query = session.sql.call_args[0][0]
        assert query.startswith("CALL MY_PROC(")
        assert query.endswith(usage_comment(options))

    @pytest.mark.parametrize(
        "token_usage, external_stages, heic_conversion",
        [
            (True, True, True),
            (False, True, True),
            (True, False, True),
            (True, True, False),
        ],
    )
    def test_the_call_ends_with_the_session_switches(
        self, token_usage, external_stages, heic_conversion
    ):
        # The CALL arguments before the trailing processed_query are run()'s
        # show_details, external_stages and heic_conversion, in that order.
        session = mock.MagicMock()
        session.get_session_stage.return_value = "@~/session_stage"
        options = DocumentReaderOptions(
            parse_mode="none",
            extraction=ExtractionSpec.from_response_format({"name": "What is it?"}),
            token_usage=token_usage,
            external_stages=external_stages,
            heic_conversion=heic_conversion,
        )
        with mock.patch(
            "snowflake.snowpark._internal.document_reader.register_extract_proc",
            return_value="MY_PROC",
        ):
            extract_with_split_procedure(session, "@stage/invoices/", options)
        params = session.sql.call_args[1]["params"]
        assert params[-4:-1] == [token_usage, external_stages, heic_conversion]
        assert params[-1] == ""


# ---------------------------------------------------------------------------
# processed_files_column -- files whose path relative to the directory read is in the
# column are skipped, on both read paths, before any AI call.
# ---------------------------------------------------------------------------


class TestRelativePrefix:
    @pytest.mark.parametrize(
        "path, prefix",
        [
            ("@DB.SCH.INVOICE_STAGE/invoices/", "@DB.SCH.INVOICE_STAGE/invoices/"),
            ("@s/invoices/a.pdf", "@s/invoices/"),
            ("@s/a/b/c/", "@s/a/b/c/"),
            ("@s/a/b/c.pdf", "@s/a/b/"),
            ("@s/a.pdf", "@s/"),
            ("@s/", "@s/"),
            ("@s", "@s/"),
            ("@~/docs/", "@~/docs/"),
            ("@%tbl/q/", "@%tbl/q/"),
            ('@"my/stage".sch/x/y/', '@"my/stage".sch/x/y/'),
        ],
    )
    def test_the_stage_and_directories_up_to_the_last_slash(self, path, prefix):
        assert relative_prefix(path) == prefix

    @pytest.mark.parametrize(
        "path",
        ["@DB.SCH.S/invoices/", "@s/invoices/a.pdf", "@s", "@~/docs/", '@"a/b".c/x/'],
    )
    def test_the_procedure_uses_the_same_rule(self, path):
        # document_extract_proc.py is uploaded standalone and keeps its own copy.
        assert proc.relative_prefix(path) == relative_prefix(path)


class TestProcessedNames:
    @staticmethod
    def _session(data_type=None, error=None):
        session = mock.MagicMock()
        names = session.table.return_value.select.return_value
        if error is not None:
            type(names).schema = mock.PropertyMock(side_effect=error)
        else:
            names.schema.fields = [mock.MagicMock(datatype=data_type or StringType())]
        return session, names

    def test_unset_option_gives_none_and_reads_nothing(self):
        session = mock.MagicMock()
        assert processed_names(session, DocumentReaderOptions()) is None
        session.table.assert_not_called()

    def test_distinct_non_null_names_of_the_column(self):
        session, names = self._session()
        options = DocumentReaderOptions(
            processed_files_column="DB.SCH.RESULTS.FILE_NAME"
        )
        result = processed_names(session, options)
        session.table.assert_called_once_with("DB.SCH.RESULTS")
        names.filter.assert_called_once()
        assert result is names.filter.return_value.distinct.return_value

    def test_an_unreadable_table_or_column_raises_1121_naming_the_reference(self):
        session, _ = self._session(error=RuntimeError("Object does not exist"))
        options = DocumentReaderOptions(processed_files_column="DB.SCH.NOPE.FILE_NAME")
        with pytest.raises(SnowparkDataframeReaderException) as exc_info:
            processed_names(session, options)
        assert exc_info.value.error_code == "1121"
        assert "DB.SCH.NOPE.FILE_NAME" in exc_info.value.message
        assert "Object does not exist" in exc_info.value.message

    @pytest.mark.parametrize("data_type", [IntegerType(), DoubleType(), BooleanType()])
    def test_a_column_that_is_not_a_string_raises_1122(self, data_type):
        session, _ = self._session(data_type)
        options = DocumentReaderOptions(processed_files_column="DB.SCH.T.ID")
        with pytest.raises(SnowparkDataframeReaderException) as exc_info:
            processed_names(session, options)
        assert exc_info.value.error_code == "1122"
        assert "DB.SCH.T.ID" in exc_info.value.message


class TestAccessSkipsProcessedFiles:
    def test_without_processed_names_every_listed_file_is_kept(self):
        session = mock.MagicMock()
        access(session, "@stage/docs/", DocumentReaderOptions())
        files_df = session.sql.return_value.select.return_value
        files_df.with_column.assert_not_called()
        files_df.join.assert_not_called()

    def test_files_are_anti_joined_on_their_path_relative_to_the_directory(self):
        session = mock.MagicMock()
        processed = mock.MagicMock()
        access(session, "@stage/invoices/", DocumentReaderOptions(), processed)
        files_df = session.sql.return_value.select.return_value
        name, relative = files_df.with_column.call_args[0]
        assert name == "_DOC_RELATIVE_PATH"
        # The relative path starts just after "@stage/invoices/".
        assert len("@stage/invoices/") + 1 in _literal_values(relative)
        joined = files_df.with_column.return_value.join
        joined.assert_called_once_with(
            processed, on="_DOC_RELATIVE_PATH", how="leftanti"
        )

    def test_the_helper_column_is_dropped_before_the_rest_of_the_read(self):
        session = mock.MagicMock()
        access(session, "@stage/invoices/", DocumentReaderOptions(), mock.MagicMock())
        files_df = session.sql.return_value.select.return_value
        selected = files_df.with_column.return_value.join.return_value.select
        selected.assert_called_once_with("SOURCE_FILE", "_DOC_STAGE_PATH")


class TestSplitProcedureSkipsProcessedFiles:
    @staticmethod
    def _call(processed):
        session = mock.MagicMock()
        session.get_session_stage.return_value = "@~/session_stage"
        options = DocumentReaderOptions(
            parse_mode="none",
            extraction=ExtractionSpec.from_response_format({"name": "What is it?"}),
        )
        with mock.patch(
            "snowflake.snowpark._internal.document_reader.register_extract_proc",
            return_value="MY_PROC",
        ):
            extract_with_split_procedure(
                session, "@stage/invoices/", options, processed
            )
        return session.sql.call_args[1]["params"]

    def test_the_procedure_gets_the_names_query(self):
        processed = mock.MagicMock()
        processed.queries = {"queries": ["SELECT 1", "SELECT DISTINCT names"]}
        assert self._call(processed)[-1] == "SELECT DISTINCT names"

    def test_it_gets_an_empty_query_without_processed_names(self):
        assert self._call(None)[-1] == ""

#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
import pytest

from snowflake.snowpark.datasource import DataSource, DataSourceReader, InputPartition

CALLS = []


class RangeDataSource(DataSource):
    @classmethod
    def name(cls):
        return "range_source"

    def schema(self):
        CALLS.append("schema")
        return "id INT"

    def reader(self, schema):
        CALLS.append("reader")
        return RangeReader()


class RangeReader(DataSourceReader):
    def partitions(self):
        CALLS.append("partitions")
        return [InputPartition(0)]

    def read(self, partition):
        CALLS.append("read")
        yield (1,)


def test_load_is_not_supported_in_local_testing(session):
    CALLS.clear()
    session.datasource.register(RangeDataSource)
    reader = session.read.format("range_source")
    with pytest.raises(NotImplementedError, match="not supported"):
        reader.load()
    with pytest.raises(NotImplementedError, match="not supported"):
        session.read.format(RangeDataSource).load()
    # server-side reads fail with the same error
    with pytest.raises(NotImplementedError, match="not supported"):
        session.read.format(RangeDataSource).option(
            "snowpark.external_access_integration", "EAI"
        ).load()
    # the data source is not called
    assert CALLS == []


def test_register_and_format_work_in_local_testing(session):
    session.datasource.register(RangeDataSource)
    assert "range_source" in session.datasource.registered_names()
    session.read.format("range_source")
    session.datasource.unregister("range_source")
    assert "range_source" not in session.datasource.registered_names()

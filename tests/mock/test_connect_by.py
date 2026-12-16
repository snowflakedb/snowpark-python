#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import pytest

from snowflake.snowpark.functions import col, prior


def test_connect_by_not_supported(session):
    df = session.create_dataframe([[1, None], [2, 1]], schema=["id", "parent_id"])
    with pytest.raises(NotImplementedError, match="connect_by"):
        df.connect_by(prior(col("id")) == col("parent_id"), start_with=col("id") == 1)

#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import pytest


def test_resample_not_supported(session):
    df = session.create_dataframe([[1, 10], [3, 8]], schema=["ts", "v"])
    with pytest.raises(NotImplementedError, match="resample"):
        df.resample("ts", 1)

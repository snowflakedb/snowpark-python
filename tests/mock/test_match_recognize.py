#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import pytest

from snowflake.snowpark.functions import col, lag, match_number


def test_match_recognize_not_supported(session):
    df = session.create_dataframe([[1, 10], [2, 8]], schema=["day", "price"])
    with pytest.raises(NotImplementedError, match="match_recognize"):
        df.match_recognize(
            pattern="DOWN",
            define={"DOWN": col("price") < lag("price")},
            order_by="day",
            measures={"m": match_number()},
        )

#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import gzip
import os
from io import BytesIO

from snowflake.snowpark._internal.file_util import compress_with_gzip_from_stream


def test_compress_with_gzip_from_stream_round_trips_and_rewinds_source():
    data = os.urandom(10000)
    src = BytesIO(data)

    compressed, size = compress_with_gzip_from_stream(src)

    assert compressed.tell() == 0
    compressed_bytes = compressed.read()
    assert size == len(compressed_bytes)
    assert gzip.decompress(compressed_bytes) == data
    assert src.tell() == 0


def test_compress_with_gzip_from_stream_reads_from_current_position():
    src = BytesIO(b"header:payload")
    src.seek(len(b"header:"))

    compressed, size = compress_with_gzip_from_stream(src)

    assert gzip.decompress(compressed.getvalue()) == b"payload"
    assert size == len(compressed.getvalue())
    assert src.tell() == 0


def test_compress_with_gzip_from_stream_empty_input():
    compressed, size = compress_with_gzip_from_stream(BytesIO())

    assert gzip.decompress(compressed.getvalue()) == b""
    assert size == len(compressed.getvalue())

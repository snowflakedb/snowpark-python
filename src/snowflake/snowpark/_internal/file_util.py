#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import gzip
from io import BytesIO
from typing import IO, Tuple


def compress_with_gzip_from_stream(src_stream: IO[bytes]) -> Tuple[BytesIO, int]:
    """Compresses the bytes from the current position of ``src_stream`` to its end with gzip.

    ``src_stream`` is rewound to position 0 afterwards.

    Returns:
        A tuple of the compressed bytes as a stream positioned at 0, and their size in bytes.
    """
    compressed_data = gzip.compress(src_stream.read())
    src_stream.seek(0)
    return BytesIO(compressed_data), len(compressed_data)

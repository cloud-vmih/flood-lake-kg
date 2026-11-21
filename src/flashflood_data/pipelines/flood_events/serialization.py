"""JSON at Spark Python boundaries, preserving UTC timestamps and binary geometry."""

import base64
import json
from datetime import datetime


def dumps(value):
    def encode(item):
        if isinstance(item, datetime):
            return item.isoformat()
        if isinstance(item, (bytes, bytearray)):
            return base64.b64encode(item).decode("ascii")
        raise TypeError(f"unsupported boundary type: {type(item).__name__}")

    return json.dumps(
        value,
        default=encode,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def geometry_bytes(value):
    return base64.b64decode(value, validate=True) if isinstance(value, str) else value

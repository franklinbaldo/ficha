"""Strict JSON decoding for the versioned publication index."""

import json


def _unique_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate manifest key: {key}")
        result[key] = value
    return result


def loads_strict_manifest(text: str) -> dict:
    payload = json.loads(text, object_pairs_hook=_unique_object)
    # Reject NaN, Infinity and float overflow (e.g. 1e999) at any depth.
    json.dumps(payload, allow_nan=False)
    if not isinstance(payload, dict):
        raise ValueError("invalid manifest object")
    return payload

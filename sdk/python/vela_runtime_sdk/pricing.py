"""Read and verify a mounted run-budget pricing snapshot."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import stat
from pathlib import Path
from typing import Literal, TypedDict, TypeGuard, cast

_MAX_TABLE_BYTES = 65_536
_MAX_INTEGER = "9007199254740991"
_VERSION = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
_INPUT = "inputNanoUsdPerMillion"
_OUTPUT = "outputNanoUsdPerMillion"
_CACHE = "cachedInputNanoUsdPerMillion"
_RATE_FIELDS = {_INPUT, _OUTPUT, _CACHE}


class PricingRef(TypedDict):
    version: str
    digest: str


class PricingTable(TypedDict):
    schemaVersion: Literal[1]
    providers: dict[str, dict[str, dict[str, int]]]


def validate_pricing_ref(value: object) -> TypeGuard[PricingRef]:
    if not isinstance(value, dict) or "version" not in value or "digest" not in value:
        return False
    version, digest = value["version"], value["digest"]
    return (
        isinstance(version, str)
        and _VERSION.fullmatch(version) is not None
        and isinstance(digest, str)
        and _DIGEST.fullmatch(digest) is not None
    )


def load_pricing_snapshot(
    ref: object,
    config_dir: str | os.PathLike[str] | None = None,
) -> tuple[PricingTable, bytes] | str:
    """Return the validated table and original bytes, or a failure reason."""
    if not validate_pricing_ref(ref):
        return "invalid pricing reference"
    if config_dir is None:
        config_dir = os.environ.get("VELA_CONFIG_DIR") or "/run/vela/config"
    digest = ref["digest"]
    path = Path(config_dir) / "pricing" / ref["version"] / f"sha256-{digest[7:]}" / "table.json"
    try:
        data = _read_table_bytes(path)
        source = data.decode("utf-8", errors="strict")
        if source.startswith("\ufeff"):
            return "pricing table has a BOM"
        table = _parse_table(source)
        if data != _canonicalize(table).encode("utf-8"):
            return "pricing table is not JCS"
        if f"sha256:{hashlib.sha256(data).hexdigest()}" != digest:
            return "pricing table digest mismatch"
        return table, data
    except UnicodeDecodeError:
        return "invalid UTF-8 in pricing table"
    except (json.JSONDecodeError, RecursionError):
        return "invalid pricing table JSON"
    except (OSError, ValueError) as error:
        return str(error)


def lookup_price(table: PricingTable, provider: str, model: str) -> dict[str, int] | None:
    """Look up an exact provider and model and fill in the effective cache rate."""
    models = table["providers"].get(provider)
    price = models.get(model) if models is not None else None
    if price is None:
        return None
    return {**price, _CACHE: price.get(_CACHE, price[_INPUT])}


def _read_table_bytes(path: Path) -> bytes:
    # Nonblocking open lets fstat reject FIFOs without waiting for a writer.
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except OSError as error:
        if error.errno == errno.ELOOP:
            raise ValueError("pricing table is not a regular file") from error
        raise
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("pricing table is not a regular file")
        data = bytearray()
        while len(data) <= _MAX_TABLE_BYTES:
            chunk = os.read(fd, _MAX_TABLE_BYTES + 1 - len(data))
            if not chunk:
                return bytes(data)
            data.extend(chunk)
        raise ValueError("pricing table exceeds 64 KiB")
    finally:
        os.close(fd)


def _parse_integer(token: str) -> int:
    if token.startswith("-"):
        _reject_number(token)
    if len(token) > len(_MAX_INTEGER) or (
        len(token) == len(_MAX_INTEGER) and token > _MAX_INTEGER
    ):
        raise ValueError("pricing integer exceeds 2^53-1")
    return int(token)


def _reject_number(_token: str) -> int:
    raise ValueError("expected nonnegative pricing integer")


def _read_properties(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields: dict[str, object] = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError("duplicate pricing property")
        if re.search(r"[\ud800-\udfff]", key):
            raise ValueError("unpaired surrogate in pricing property name")
        fields[key] = value
    return fields


def _require_object(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError("expected '{' in pricing table")
    return value


def _check_id(value: str, kind: str, max_bytes: int) -> None:
    if not 1 <= len(value.encode("utf-8")) <= max_bytes:
        raise ValueError(f"invalid pricing {kind} ID length")


def _parse_table(source: str) -> PricingTable:
    parsed = json.loads(
        source,
        object_pairs_hook=_read_properties,
        parse_int=_parse_integer,
        parse_float=_reject_number,
        parse_constant=_reject_number,
    )
    table = _require_object(parsed)
    if table.keys() - {"providers", "schemaVersion"}:
        raise ValueError("unknown pricing table field")
    if table.keys() != {"providers", "schemaVersion"}:
        raise ValueError("missing pricing table fields")
    if type(table["schemaVersion"]) is not int:
        raise ValueError("expected nonnegative pricing integer")
    if table["schemaVersion"] != 1:
        raise ValueError("invalid pricing schemaVersion")

    providers = _require_object(table["providers"])
    model_count = 0
    for provider_count, (provider, provider_models) in enumerate(providers.items(), 1):
        if provider_count > 64:
            raise ValueError("too many pricing providers")
        _check_id(provider, "provider", 64)
        models = _require_object(provider_models)
        if not models:
            raise ValueError("empty pricing provider")
        for model, model_rates in models.items():
            model_count += 1
            if model_count > 512:
                raise ValueError("too many pricing models")
            _check_id(model, "model", 256)
            rates = _require_object(model_rates)
            if rates.keys() - _RATE_FIELDS:
                raise ValueError("unknown pricing rate field")
            if any(type(rate) is not int for rate in rates.values()):
                raise ValueError("expected nonnegative pricing integer")
            if _INPUT not in rates or _OUTPUT not in rates:
                raise ValueError("missing input or output price")
    return cast(PricingTable, table)


def _canonicalize(table: PricingTable) -> str:
    def order_properties(value: object) -> object:
        if isinstance(value, dict):
            # JCS orders UTF-16 code units, which differs from Python's code point order.
            return {
                key: order_properties(value[key])
                for key in sorted(value, key=lambda key: key.encode("utf-16-be"))
            }
        return value

    return json.dumps(order_properties(table), ensure_ascii=False, separators=(",", ":"))

"""Deterministic SHA-256 Hash Key & Hash Diff generator for Data Vault 2.0 (CHAR(64))."""

import hashlib
from typing import Any

from src.domain.enums import (
    STATUS_TO_SENTINEL,
    ZERO_HASH_KEY_UNKNOWN,
    ClientStatus,
)

DELIMITER = "||"
NULL_PLACEHOLDER = "UNKNOWN"


def normalize_token(value: Any, placeholder: str = NULL_PLACEHOLDER) -> str:
    """Normalize any scalar value to a deterministic trimmed uppercase string."""
    if value is None:
        return placeholder
    text = str(value).strip()
    if not text or text.upper() in ("NULL", "NONE", "NAN", "N/A", "^^"):
        return placeholder
    return text.upper()


def compute_sha256_hex(*fields: Any, placeholder: str = NULL_PLACEHOLDER) -> str:
    """
    Compute a 64-character lowercase hexadecimal SHA-256 hash over one or more fields.
    Follows the golden rules from 'Ideas para los nulos.docx':
    1. Normalization (TRIM + UPPER)
    2. Null replacement with consistent placeholder ('UNKNOWN')
    3. Concatenation with strong delimiter ('||')
    4. String conversion before UTF-8 hashing
    """
    normalized_parts = [normalize_token(f, placeholder=placeholder) for f in fields]
    payload = DELIMITER.join(normalized_parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest().lower()


def compute_client_hash_key(
    customer_id: str | None,
    client_status: ClientStatus = ClientStatus.IDENTIFIED,
    use_zero_key_for_unknown: bool = True,
) -> str:
    """
    Compute the Data Vault 2.0 hub_cliente_hk (CHAR(64)).
    If customer_id is missing/null and use_zero_key_for_unknown is True, returns the Ghost Record Zero Key
    or status-specific Ghost Key so referential integrity in Links is preserved without collisions.
    """
    if customer_id is not None and str(customer_id).strip() != "" and client_status == ClientStatus.IDENTIFIED:
        return compute_sha256_hex(customer_id)

    if use_zero_key_for_unknown:
        sentinel = STATUS_TO_SENTINEL.get(client_status)
        return sentinel.hash_key if sentinel else ZERO_HASH_KEY_UNKNOWN

    return compute_sha256_hex(NULL_PLACEHOLDER)


def compute_anonymous_transaction_client_id(
    tienda_id: Any,
    order_id: Any,
    fecha_venta: Any,
    pos_id: str = "POS01",
) -> str:
    """
    Variant B from specification: Non-linkable anonymous transaction-level client identifier.
    anon_client_id = 'ANON_' + hash(store_id || pos_id || ticket_id || sale_date)[:16]
    For technical traceability without collapsing transactions or inventing a real person.
    """
    digest = compute_sha256_hex(tienda_id, pos_id, order_id, fecha_venta)
    return f"ANON_{digest[:16].upper()}"

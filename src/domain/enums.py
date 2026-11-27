"""Enumerations and Value Objects for Null Classification, Sentinel Keys, and Ghost Records."""

from dataclasses import dataclass
from enum import Enum


class NullReason(str, Enum):
    """Classification of why a key or attribute is null or invalid."""

    NOT_NULL = "NOT_NULL"
    WALKIN_NO_LOYALTY = "WALKIN_NO_LOYALTY"
    MISSING_AT_POS = "MISSING_AT_POS"
    BROKEN_FK = "BROKEN_FK"
    PRIVACY_SUPPRESSED = "PRIVACY_SUPPRESSED"
    LATE_ARRIVING = "LATE_ARRIVING"
    CAPTURE_ERROR = "CAPTURE_ERROR"
    EMPTY_PREFERENCES = "EMPTY_PREFERENCES"


class ClientStatus(str, Enum):
    """Explicit classification status for customer identity on transactions (from specification)."""

    IDENTIFIED = "IDENTIFIED"
    ANON_WALKIN = "ANON_WALKIN"
    UNKNOWN_MISSING = "UNKNOWN_MISSING"
    UNKNOWN_BROKEN_FK = "UNKNOWN_BROKEN_FK"
    ANON_PRIVACY = "ANON_PRIVACY"
    PENDING_MATCH = "PENDING_MATCH"


class QuarantineErrorCode(str, Enum):
    """Error codes for records routed to the quarantine staging table."""

    NULL_CLIENT = "NULL_CLIENT"
    BROKEN_FK = "BROKEN_FK"
    INVALID_FORMAT = "INVALID_FORMAT"
    OUT_OF_RANGE_METRIC = "OUT_OF_RANGE_METRIC"


@dataclass(frozen=True)
class SentinelMember:
    """Special dimension sentinel member for Dimensional Data Marts (Variant A) and Ghost Records (Data Vault)."""

    surrogate_key: int
    business_key: str
    nombre: str
    tipo: str
    hash_key: str


# Data Vault 2.0 SHA-256 Ghost / Zero Keys (64 hex chars as required by CHAR(64) in data_vault.sql)
ZERO_HASH_KEY_UNKNOWN = "0" * 64
GHOST_HASH_KEY_WALKIN = "1" * 64
GHOST_HASH_KEY_PRIVACY = "2" * 64
GHOST_HASH_KEY_BROKEN_FK = "3" * 64
GHOST_HASH_KEY_LATE = "4" * 64

SENTINEL_UNKNOWN = SentinelMember(
    surrogate_key=-1,
    business_key="UNKNOWN",
    nombre="Cliente no identificado",
    tipo="Desconocido",
    hash_key=ZERO_HASH_KEY_UNKNOWN,
)

SENTINEL_ANON_WALKIN = SentinelMember(
    surrogate_key=-2,
    business_key="ANON_WALKIN",
    nombre="Cliente anónimo de tienda",
    tipo="Anónimo",
    hash_key=GHOST_HASH_KEY_WALKIN,
)

SENTINEL_ANON_PRIVACY = SentinelMember(
    surrogate_key=-3,
    business_key="ANON_PRIVACY",
    nombre="Cliente anonimizado por privacidad",
    tipo="Privacidad",
    hash_key=GHOST_HASH_KEY_PRIVACY,
)

SENTINEL_BROKEN_FK = SentinelMember(
    surrogate_key=-4,
    business_key="UNKNOWN_BROKEN_FK",
    nombre="Cliente con FK rota (En cuarentena/reconciliación)",
    tipo="FK Rota",
    hash_key=GHOST_HASH_KEY_BROKEN_FK,
)

SENTINEL_PENDING_MATCH = SentinelMember(
    surrogate_key=-5,
    business_key="PENDING_MATCH",
    nombre="Cliente pendiente de llegada tardía",
    tipo="Carga Tardía",
    hash_key=GHOST_HASH_KEY_LATE,
)

ALL_CLIENT_SENTINELS: tuple[SentinelMember, ...] = (
    SENTINEL_UNKNOWN,
    SENTINEL_ANON_WALKIN,
    SENTINEL_ANON_PRIVACY,
    SENTINEL_BROKEN_FK,
    SENTINEL_PENDING_MATCH,
)

STATUS_TO_SENTINEL: dict[ClientStatus, SentinelMember] = {
    ClientStatus.UNKNOWN_MISSING: SENTINEL_UNKNOWN,
    ClientStatus.ANON_WALKIN: SENTINEL_ANON_WALKIN,
    ClientStatus.ANON_PRIVACY: SENTINEL_ANON_PRIVACY,
    ClientStatus.UNKNOWN_BROKEN_FK: SENTINEL_BROKEN_FK,
    ClientStatus.PENDING_MATCH: SENTINEL_PENDING_MATCH,
}

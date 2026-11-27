"""Pure deterministic data cleaning, normalization, and parsing functions."""

from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

REGION_MAP: dict[str, str] = {
    "OCC": "Occidente",
    "OCCIDENTE": "Occidente",
    "O": "Occidente",
    "C": "Centro",
    "CENTRO": "Centro",
    "CEN": "Centro",
    "OTE": "Oriente",
    "ORIENTE": "Oriente",
    "ORI": "Oriente",
}

CATEGORY_MAP: dict[str, str] = {
    "HOGAR": "Hogar",
    "LIMPIEZA": "Limpieza",
    "JUGUETE": "Juguete",
    "JUGUETES": "Juguete",
    "ELECTRONICO": "Electrónico",
    "ELECTRÓNICO": "Electrónico",
    "ALIMENTO": "Alimento",
    "ALIMENTOS": "Alimento",
    "LACTEO": "Lácteo",
    "LÁCTEO": "Lácteo",
    "LACTEOS": "Lácteo",
    "LÁCTEOS": "Lácteo",
}

COUNTRY_MAP: dict[str, str] = {
    "USA": "Estados Unidos",
    "US": "Estados Unidos",
    "U.S.A.": "Estados Unidos",
    "ESTADOS UNIDOS": "Estados Unidos",
    "PERU": "Perú",
    "PERÚ": "Perú",
    "ESPANA": "España",
    "ESPAÑA": "España",
    "MEXICO": "México",
    "MÉXICO": "México",
    "CHILE": "Chile",
    "COLOMBIA": "Colombia",
    "ARGENTINA": "Argentina",
}


def is_null_or_empty(val: Any) -> bool:
    """Return True if value represents a missing, null, or empty field."""
    if val is None:
        return True
    if isinstance(val, (list, tuple, set, dict)):
        return len(val) == 0
    s = str(val).strip()
    return s == "" or s.upper() in ("NULL", "NONE", "NAN", "N/A", "NA", "UNDEFINED", "^^")


def clean_business_key(val: Any) -> str | None:
    """
    Normalize a natural Business Key (e.g. '16.0' -> '16', ' 23 ' -> '23').
    Returns None if the input is null or empty.
    """
    if is_null_or_empty(val):
        return None
    s = str(val).strip()
    try:
        f_val = float(s)
        if f_val.is_integer():
            return str(int(f_val))
    except ValueError:
        pass
    return s.upper()


def clean_person_or_entity_name(val: Any) -> str | None:
    """Normalize names to clean Title Case while preserving spaces and numbers."""
    if is_null_or_empty(val):
        return None
    words = str(val).strip().split()
    cleaned_words = []
    for w in words:
        if w.upper() in ("S.A.", "S.L.", "TRD", "CIMEX", "USA"):
            cleaned_words.append(w.upper())
        else:
            cleaned_words.append(w.capitalize())
    return " ".join(cleaned_words)


def normalize_region(val: Any) -> str:
    """Standardize region variants ('Occ', 'Ote', 'C', 'occidente', etc.) to canonical regions."""
    if is_null_or_empty(val):
        return "UNKNOWN"
    key = str(val).strip().upper()
    return REGION_MAP.get(key, str(val).strip().title())


def normalize_category(val: Any) -> str:
    """Standardize product category or preference names."""
    if is_null_or_empty(val):
        return "UNKNOWN"
    key = str(val).strip().upper()
    return CATEGORY_MAP.get(key, str(val).strip().title())


def normalize_country(val: Any) -> str:
    """Standardize country names ('USA' -> 'Estados Unidos', 'Peru' -> 'Perú', 'Espana' -> 'España')."""
    if is_null_or_empty(val):
        return "UNKNOWN"
    key = str(val).strip().upper()
    return COUNTRY_MAP.get(key, str(val).strip().title())


def parse_flexible_date(val: Any) -> date | None:
    """Parse dates across ISO ('YYYY-MM-DD') and Latin American ('DD/MM/YYYY') formats."""
    if is_null_or_empty(val):
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    s = str(val).strip()
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%d-%m-%Y", "%m/%d/%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def parse_decimal(val: Any, places: str = "0.01") -> Decimal | None:
    """Parse monetary or decimal strings containing currency symbols ('$') or commas ('34,69')."""
    if is_null_or_empty(val):
        return None
    cleaned = str(val).replace("$", "").replace("€", "").replace(" ", "").replace(",", ".").strip()
    try:
        return Decimal(cleaned).quantize(Decimal(places))
    except (InvalidOperation, ValueError):
        return None


def parse_integer(val: Any) -> int | None:
    """Parse integer values safely from strings or float strings."""
    if is_null_or_empty(val):
        return None
    cleaned = str(val).replace(",", ".").strip()
    try:
        return int(float(cleaned))
    except ValueError:
        return None

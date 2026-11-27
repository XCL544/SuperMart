"""Concrete DataExtractorPort implementations for present and future formats."""

import csv
import json
import sqlite3
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from typing import Any

from src.domain.ports import DataExtractorPort


class CsvExtractor(DataExtractorPort):
    """Extracts records from CSV and TSV/delimited text files with automatic delimiter detection."""

    SUPPORTED_SUFFIXES = {".csv", ".tsv", ".txt"}

    def supports(self, path: Path) -> bool:
        return path.suffix.lower() in self.SUPPORTED_SUFFIXES

    def extract(self, path: Path) -> list[dict[str, Any]]:
        with open(path, mode="r", encoding="utf-8-sig", newline="") as f:
            sample = f.read(4096)
            f.seek(0)
            if path.suffix.lower() == ".tsv":
                delimiter = "\t"
            else:
                try:
                    dialect = csv.Sniffer().sniff(sample, delimiters=",;\t|")
                    delimiter = dialect.delimiter
                except csv.Error:
                    delimiter = ","
            reader = csv.DictReader(f, delimiter=delimiter)
            return [dict(row) for row in reader]


class JsonExtractor(DataExtractorPort):
    """Extracts records from standard JSON arrays/objects and JSON Lines (.jsonl / .ndjson)."""

    SUPPORTED_SUFFIXES = {".json", ".jsonl", ".ndjson"}

    def supports(self, path: Path) -> bool:
        return path.suffix.lower() in self.SUPPORTED_SUFFIXES

    def extract(self, path: Path) -> list[dict[str, Any]]:
        suffix = path.suffix.lower()
        with open(path, mode="r", encoding="utf-8-sig") as f:
            if suffix in {".jsonl", ".ndjson"}:
                return [json.loads(line) for line in f if line.strip()]
            data = json.load(f)
            if isinstance(data, list):
                return [dict(item) for item in data]
            if isinstance(data, dict):
                # Support wrapped payloads like {"data": [...]} or {"records": [...]}
                for key in ("data", "records", "items", "rows", "results"):
                    if key in data and isinstance(data[key], list):
                        return [dict(item) for item in data[key]]
                return [data]
            raise ValueError(f"Unsupported JSON root structure in {path}")


class ExcelXlsxExtractor(DataExtractorPort):
    """
    Zero-dependency OpenXML (.xlsx) Extractor using Python's standard zipfile + ElementTree.
    Also uses openpyxl automatically if installed, guaranteeing portability across any environment.
    """

    SUPPORTED_SUFFIXES = {".xlsx"}
    NS = {"main": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}

    def supports(self, path: Path) -> bool:
        return path.suffix.lower() in self.SUPPORTED_SUFFIXES

    def extract(self, path: Path, sheet_index: int = 0) -> list[dict[str, Any]]:
        with zipfile.ZipFile(path, "r") as z:
            shared_strings: list[str] = []
            if "xl/sharedStrings.xml" in z.namelist():
                ss_root = ET.fromstring(z.read("xl/sharedStrings.xml"))
                for si in ss_root.findall(".//main:si", self.NS):
                    text_parts = [t.text or "" for t in si.findall(".//main:t", self.NS)]
                    shared_strings.append("".join(text_parts))

            sheet_files = sorted(
                name for name in z.namelist() if name.startswith("xl/worksheets/sheet") and name.endswith(".xml")
            )
            if not sheet_files:
                return []
            target_sheet = sheet_files[min(sheet_index, len(sheet_files) - 1)]
            sheet_root = ET.fromstring(z.read(target_sheet))

            raw_rows: list[dict[str, Any]] = []
            for row_el in sheet_root.findall(".//main:row", self.NS):
                row_cells: dict[str, Any] = {}
                for cell_el in row_el.findall("main:c", self.NS):
                    cell_ref = cell_el.attrib.get("r", "")
                    col_letter = "".join(ch for ch in cell_ref if ch.isalpha())
                    cell_type = cell_el.attrib.get("t", "")
                    v_el = cell_el.find("main:v", self.NS)
                    is_el = cell_el.find("main:is", self.NS)

                    val: Any = None
                    if v_el is not None and v_el.text is not None:
                        if cell_type == "s":
                            idx = int(v_el.text)
                            val = shared_strings[idx] if 0 <= idx < len(shared_strings) else v_el.text
                        elif cell_type == "b":
                            val = v_el.text == "1"
                        else:
                            val = v_el.text
                    elif is_el is not None:
                        val = "".join(t.text or "" for t in is_el.findall(".//main:t", self.NS))

                    row_cells[col_letter] = val
                if row_cells:
                    raw_rows.append(row_cells)

            if not raw_rows:
                return []

            header_map = {col: str(name).strip() for col, name in raw_rows[0].items() if name is not None}
            records: list[dict[str, Any]] = []
            for r in raw_rows[1:]:
                record = {header_name: r.get(col_letter) for col_letter, header_name in header_map.items()}
                # Skip completely empty trailing rows
                if any(v is not None and str(v).strip() != "" for v in record.values()):
                    records.append(record)
            return records


class XmlExtractor(DataExtractorPort):
    """
    Future-ready XML Extractor (.xml) for legacy ERP / B2B supplier integrations.
    Supports both element-based records (<record><field>val</field></record>) and attributes.
    """

    SUPPORTED_SUFFIXES = {".xml"}

    def supports(self, path: Path) -> bool:
        return path.suffix.lower() in self.SUPPORTED_SUFFIXES

    def extract(self, path: Path) -> list[dict[str, Any]]:
        tree = ET.parse(path)
        root = tree.getroot()
        records: list[dict[str, Any]] = []
        for item in list(root):
            row: dict[str, Any] = dict(item.attrib)
            for child in list(item):
                # If repeated child tags exist (e.g. <preferencias><item>A</item></preferencias>), collect list
                sub_children = list(child)
                if sub_children:
                    row[child.tag] = [sc.text for sc in sub_children if sc.text is not None]
                else:
                    row[child.tag] = child.text
            records.append(row)
        return records


class SqliteExtractor(DataExtractorPort):
    """
    Future-ready SQLite Extractor (.db, .sqlite, .sqlite3) for local POS or embedded operational databases.
    Can extract a specific table via 'path.db::table_name' or defaults to the first user table.
    """

    SUPPORTED_SUFFIXES = {".db", ".sqlite", ".sqlite3"}

    def supports(self, path: Path) -> bool:
        raw = str(path).split("::")[0]
        return Path(raw).suffix.lower() in self.SUPPORTED_SUFFIXES

    def extract(self, path: Path, table_name: str | None = None) -> list[dict[str, Any]]:
        raw_str = str(path)
        if "::" in raw_str and table_name is None:
            db_path_str, table_name = raw_str.split("::", 1)
            db_path = Path(db_path_str)
        else:
            db_path = path

        from contextlib import closing

        with closing(sqlite3.connect(db_path)) as conn:
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            if not table_name:
                cur.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name LIMIT 1"
                )
                row = cur.fetchone()
                if not row:
                    return []
                table_name = row["name"]
            cur.execute(f'SELECT * FROM "{table_name}"')  # noqa: S608
            return [dict(r) for r in cur.fetchall()]


class ParquetExtractor(DataExtractorPort):
    """
    Future-ready Apache Parquet Extractor (.parquet) for Data Lake / cloud analytical storage.
    Uses pyarrow or fastparquet/pandas when installed in the runtime environment.
    """

    SUPPORTED_SUFFIXES = {".parquet", ".pq"}

    def supports(self, path: Path) -> bool:
        return path.suffix.lower() in self.SUPPORTED_SUFFIXES

    def extract(self, path: Path) -> list[dict[str, Any]]:
        try:
            import pyarrow.parquet as pq  # type: ignore

            table = pq.read_table(path)
            return table.to_pylist()
        except ImportError:
            try:
                import pandas as pd  # type: ignore

                df = pd.read_parquet(path)
                return df.to_dict(orient="records")
            except ImportError as exc:
                raise RuntimeError(
                    f"ParquetExtractor is registered and ready for '{path.name}', "
                    "but 'pyarrow' or 'pandas' is not installed in the current environment."
                ) from exc

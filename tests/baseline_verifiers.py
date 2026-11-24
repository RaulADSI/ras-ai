"""Independent test-only baseline package verifiers.

They intentionally do not import the baseline generator or reuse its hashing.
"""
import hashlib
import json
import sqlite3
from pathlib import Path


REQUIRED_FILES = frozenset({"baseline.db", "manifest.json", "provenance.json", "integrity.json"})


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def schema_model(connection):
    """Capture tables, indexes, triggers, columns and DDL independently."""
    objects = connection.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master "
        "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
    ).fetchall()
    tables = {}
    for obj_type, name, table, ddl in objects:
        if obj_type == "table":
            tables[name] = [tuple(row) for row in connection.execute(f'PRAGMA table_info("{name}")')]
    return {"objects": [tuple(row) for row in objects], "columns": tables}


def content_model(connection):
    """Preserves SQLite values, NULLs and duplicate rows; ordering is canonical."""
    tables = [row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    )]
    result = {}
    for table in tables:
        columns = [row[1] for row in connection.execute(f'PRAGMA table_info("{table}")')]
        rows = connection.execute(f'SELECT * FROM "{table}"').fetchall()
        encoded = [canonical([_typed(value) for value in row]) for row in rows]
        result[table] = {"columns": columns, "rows": sorted(encoded)}
    return result


def _typed(value):
    if value is None:
        return {"type": "null", "value": None}
    if isinstance(value, bytes):
        return {"type": "blob", "value": value.hex()}
    return {"type": type(value).__name__, "value": value}


def database_evidence(path):
    connection = sqlite3.connect(Path(path))
    try:
        return {"integrity": connection.execute("PRAGMA integrity_check").fetchone()[0],
                "schema": schema_model(connection), "content": content_model(connection)}
    finally:
        connection.close()


def verify_package(path):
    path = Path(path)
    names = {entry.name for entry in path.iterdir()}
    if names != REQUIRED_FILES:
        raise AssertionError(f"unexpected package files: {names}")
    docs = {name: json.loads((path / name).read_text(encoding="utf-8")) for name in REQUIRED_FILES - {"baseline.db"}}
    evidence = database_evidence(path / "baseline.db")
    if evidence["integrity"] != "ok":
        raise AssertionError("backup integrity failure")
    return docs, evidence

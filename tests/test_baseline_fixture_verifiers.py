import sqlite3

import pytest

from tests.baseline_verifiers import content_model, database_evidence, schema_model, verify_package


def synthetic_ledger(path):
    connection = sqlite3.connect(path)
    connection.executescript("""
      CREATE TABLE facts(id INTEGER PRIMARY KEY, note TEXT, nullable TEXT, amount REAL CHECK(amount >= 0));
      CREATE TABLE duplicate_rows(value TEXT, marker INTEGER);
      CREATE INDEX facts_note_idx ON facts(note);
      CREATE TRIGGER facts_no_delete BEFORE DELETE ON facts BEGIN SELECT RAISE(ABORT, 'immutable'); END;
    """)
    connection.executemany("INSERT INTO facts(note,nullable,amount) VALUES (?,?,?)", [
        ("alpha", None, 1.0), ("beta", "", 2.5)])
    connection.executemany("INSERT INTO duplicate_rows VALUES (?,?)", [("same", 1), ("same", 1)])
    connection.commit()
    return connection


def test_independent_schema_verifier_detects_index_and_column_difference(tmp_path):
    left = synthetic_ledger(tmp_path / "left.db")
    right = synthetic_ledger(tmp_path / "right.db")
    assert schema_model(left) == schema_model(right)
    right.execute("DROP INDEX facts_note_idx")
    right.execute("ALTER TABLE facts ADD COLUMN changed TEXT")
    assert schema_model(left) != schema_model(right)
    left.close(); right.close()


def test_independent_content_verifier_preserves_nulls_duplicates_and_value_changes(tmp_path):
    left = synthetic_ledger(tmp_path / "left.db")
    right = synthetic_ledger(tmp_path / "right.db")
    assert content_model(left) == content_model(right)
    right.execute("UPDATE facts SET note='changed' WHERE id=1")
    # Same table shape and row counts, but a distinct logical content model.
    assert content_model(left) != content_model(right)
    assert len(content_model(left)["duplicate_rows"]["rows"]) == 2
    left.close(); right.close()


def test_package_verifier_rejects_missing_and_extra_artifacts(tmp_path):
    package = tmp_path / "package"; package.mkdir()
    with pytest.raises(AssertionError, match="unexpected"):
        verify_package(package)
    (package / "baseline.db").write_bytes(b"not sqlite")
    for name in ("manifest.json", "provenance.json", "integrity.json"):
        (package / name).write_text("{}", encoding="utf-8")
    (package / "extra.txt").write_text("x", encoding="utf-8")
    with pytest.raises(AssertionError, match="unexpected"):
        verify_package(package)


def test_database_evidence_detects_corruption(tmp_path):
    path = tmp_path / "corrupt.db"; path.write_bytes(b"not a sqlite database")
    with pytest.raises(sqlite3.DatabaseError):
        database_evidence(path)

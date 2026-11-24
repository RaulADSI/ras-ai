"""Create and verify a frozen manifest containing only currently pending review items.

This is deliberately an evidence builder: it opens the ledger read-only and
never creates a review request, submission, job, batch, CSV, or import.
"""
import argparse
import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path


SCHEMA_VERSION = 1
MANIFEST_TYPE = "incremental_review_manifest"


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def read_json(path):
    with Path(path).open(encoding="utf-8") as handle:
        return json.load(handle)


def freeze(source_manifest, conn, *, frozen_at=None):
    """Return a new immutable incremental manifest from the current DB state."""
    if not isinstance(source_manifest, dict) or not isinstance(source_manifest.get("request_id"), str):
        raise ValueError("Source manifest must identify exactly one request")
    source_items = source_manifest.get("items")
    if not isinstance(source_items, list) or not source_items:
        raise ValueError("Source manifest items are required")
    request_id = source_manifest["request_id"]
    source_by_tx = {item.get("transaction_id"): item for item in source_items if isinstance(item, dict)}
    if len(source_by_tx) != len(source_items) or any(not isinstance(tx, int) for tx in source_by_tx):
        raise ValueError("Source manifest has duplicate or invalid transaction IDs")
    request = conn.execute(
        "SELECT request_id,company,currency,status,version FROM review_requests WHERE request_id=?", (request_id,)
    ).fetchone()
    if request is None:
        raise ValueError("Request is unavailable")
    rows = conn.execute(
        """SELECT i.item_id,i.transaction_id,i.status,i.snapshot_json,p.provenance_hash
             FROM review_items i
             JOIN transaction_provenance p ON p.transaction_id=i.transaction_id
             WHERE i.request_id=? ORDER BY i.transaction_id""",
        (request_id,),
    ).fetchall()
    if len(rows) != len(source_items) or {row[1] for row in rows} != set(source_by_tx):
        raise ValueError("Ledger items do not exactly match the source manifest")
    pending, excluded = [], []
    for item_id, transaction_id, status, snapshot_json, provenance_hash in rows:
        source = source_by_tx[transaction_id]
        if source.get("historical_provenance") != provenance_hash:
            raise ValueError("Source manifest provenance differs from the ledger")
        if not isinstance(source.get("source_row"), int) or not isinstance(source.get("amount_cents"), int):
            raise ValueError("Source manifest protected fields are invalid")
        if source.get("company") != request[1]:
            raise ValueError("Source manifest company differs from the request")
        record = dict(
            transaction_id=transaction_id,
            review_item_id=item_id,
            provenance_hash=provenance_hash,
            source_row=source["source_row"],
            amount_cents=source["amount_cents"],
            company=request[1],
            snapshot_sha256=hashlib.sha256(snapshot_json.encode("utf-8")).hexdigest(),
            request_version=request[4],
            pending_status_at_freeze="PENDING",
        )
        if status == "PENDING":
            pending.append(record)
        else:
            excluded.append(dict(transaction_id=transaction_id, status_at_freeze=status))
    if not pending:
        raise ValueError("No pending items are available for an incremental manifest")
    if len({item["transaction_id"] for item in pending}) != len(pending):
        raise ValueError("Duplicate pending transaction ID")
    if len({item["provenance_hash"] for item in pending}) != len(pending):
        raise ValueError("Duplicate pending provenance hash")
    body = dict(
        schema_version=SCHEMA_VERSION,
        manifest_type=MANIFEST_TYPE,
        source_request_id=request[0],
        source_manifest_sha256=sha256(source_manifest),
        frozen_at=frozen_at or datetime.now(timezone.utc).isoformat(timespec="seconds"),
        request_identity=dict(company=request[1], currency=request[2], status=request[3], version=request[4]),
        source_item_count=len(source_items),
        excluded_non_pending=excluded,
        pending_item_count=len(pending),
        items=pending,
    )
    return dict(body, manifest_sha256=sha256(body))


def verify(manifest):
    """Validate self-integrity and the local one-to-one item constraints."""
    if not isinstance(manifest, dict) or manifest.get("schema_version") != SCHEMA_VERSION:
        raise ValueError("Unsupported incremental manifest schema")
    stored = manifest.get("manifest_sha256")
    body = dict(manifest)
    body.pop("manifest_sha256", None)
    if not isinstance(stored, str) or stored != sha256(body):
        raise ValueError("Manifest hash mismatch")
    items = manifest.get("items")
    if not isinstance(items, list) or len(items) != manifest.get("pending_item_count"):
        raise ValueError("Pending item count mismatch")
    required = {"transaction_id", "review_item_id", "provenance_hash", "source_row", "amount_cents", "company",
                "snapshot_sha256", "request_version", "pending_status_at_freeze"}
    if any(not isinstance(item, dict) or set(item) != required or item["pending_status_at_freeze"] != "PENDING" for item in items):
        raise ValueError("Invalid pending item")
    if len({item["transaction_id"] for item in items}) != len(items):
        raise ValueError("Duplicate transaction ID")
    if len({item["provenance_hash"] for item in items}) != len(items):
        raise ValueError("Duplicate provenance hash")
    return dict(pending_item_count=len(items), transaction_ids=[item["transaction_id"] for item in items],
                manifest_sha256=stored)


def create(database, source_manifest_path, output, *, frozen_at=None):
    output = Path(output)
    if output.exists():
        raise FileExistsError("Refusing to overwrite a frozen incremental manifest")
    source_manifest = read_json(source_manifest_path)
    database_uri = Path(database).resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(database_uri, uri=True)
    try:
        manifest = freeze(source_manifest, conn, frozen_at=frozen_at)
    finally:
        conn.close()
    verify(manifest)
    output.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return verify(read_json(output))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--source-manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--frozen-at", help="UTC timestamp for reproducible evidence")
    args = parser.parse_args()
    print(json.dumps(create(args.database, args.source_manifest, args.output, frozen_at=args.frozen_at), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

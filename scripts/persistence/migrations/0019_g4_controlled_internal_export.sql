CREATE TABLE g4_internal_export_batches (
    batch_id TEXT PRIMARY KEY,
    selection_hash TEXT NOT NULL UNIQUE CHECK(length(selection_hash)=64),
    authorization_hash TEXT NOT NULL CHECK(length(authorization_hash)=64),
    responsible TEXT NOT NULL,
    reason TEXT NOT NULL,
    currency TEXT NOT NULL CHECK(length(currency)=3),
    item_count INTEGER NOT NULL CHECK(item_count > 0),
    total_cents INTEGER NOT NULL,
    snapshot_json TEXT NOT NULL,
    csv_sha256 TEXT NOT NULL CHECK(length(csv_sha256)=64),
    csv_bytes INTEGER NOT NULL CHECK(csv_bytes > 0),
    output_path TEXT NOT NULL,
    created_at_utc TEXT NOT NULL
);
CREATE TABLE g4_internal_export_items (
    batch_id TEXT NOT NULL REFERENCES g4_internal_export_batches(batch_id),
    source_item_id TEXT NOT NULL,
    candidate_id TEXT NOT NULL REFERENCES g4_allocation_candidates(candidate_id),
    candidate_hash TEXT NOT NULL CHECK(length(candidate_hash)=64),
    gate_evidence_hash TEXT NOT NULL CHECK(length(gate_evidence_hash)=64),
    transaction_id INTEGER NOT NULL REFERENCES transactions(id),
    amount_cents INTEGER NOT NULL,
    snapshot_json TEXT NOT NULL,
    snapshot_hash TEXT NOT NULL CHECK(length(snapshot_hash)=64),
    PRIMARY KEY(batch_id,source_item_id),
    UNIQUE(batch_id,candidate_id,source_item_id)
);
CREATE TABLE g4_internal_export_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL REFERENCES g4_internal_export_batches(batch_id),
    event_type TEXT NOT NULL CHECK(event_type IN ('MATERIALIZATION_INTENT','MATERIALIZED')),
    evidence_json TEXT NOT NULL,
    evidence_hash TEXT NOT NULL CHECK(length(evidence_hash)=64),
    created_at_utc TEXT NOT NULL,
    UNIQUE(batch_id,event_type)
);
CREATE TRIGGER g4_internal_export_batches_no_update BEFORE UPDATE ON g4_internal_export_batches
BEGIN SELECT RAISE(ABORT, 'G4 internal export batch is immutable'); END;
CREATE TRIGGER g4_internal_export_batches_no_delete BEFORE DELETE ON g4_internal_export_batches
BEGIN SELECT RAISE(ABORT, 'G4 internal export batch is immutable'); END;
CREATE TRIGGER g4_internal_export_items_no_update BEFORE UPDATE ON g4_internal_export_items
BEGIN SELECT RAISE(ABORT, 'G4 internal export item is immutable'); END;
CREATE TRIGGER g4_internal_export_items_no_delete BEFORE DELETE ON g4_internal_export_items
BEGIN SELECT RAISE(ABORT, 'G4 internal export item is immutable'); END;
CREATE TRIGGER g4_internal_export_events_no_update BEFORE UPDATE ON g4_internal_export_events
BEGIN SELECT RAISE(ABORT, 'G4 internal export event is immutable'); END;
CREATE TRIGGER g4_internal_export_events_no_delete BEFORE DELETE ON g4_internal_export_events
BEGIN SELECT RAISE(ABORT, 'G4 internal export event is immutable'); END;

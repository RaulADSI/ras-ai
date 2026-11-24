CREATE TABLE g4_csv_materializations (
    batch_id TEXT PRIMARY KEY REFERENCES g4_internal_export_batches(batch_id),
    csv_sha256 TEXT NOT NULL CHECK(length(csv_sha256)=64),
    transaction_set_hash TEXT NOT NULL CHECK(length(transaction_set_hash)=64),
    selection_snapshot_hash TEXT NOT NULL CHECK(length(selection_snapshot_hash)=64),
    selection_snapshot_json TEXT NOT NULL,
    rule_set_version TEXT NOT NULL,
    batch_total_cents INTEGER NOT NULL,
    generated_at_utc TEXT NOT NULL,
    file_path TEXT NOT NULL,
    materialization_hash TEXT NOT NULL UNIQUE CHECK(length(materialization_hash)=64)
);
CREATE TABLE g4_financial_approval_events (
    approval_id TEXT PRIMARY KEY,
    batch_id TEXT NOT NULL REFERENCES g4_csv_materializations(batch_id),
    csv_sha256 TEXT NOT NULL CHECK(length(csv_sha256)=64),
    transaction_set_hash TEXT NOT NULL CHECK(length(transaction_set_hash)=64),
    selection_snapshot_hash TEXT NOT NULL CHECK(length(selection_snapshot_hash)=64),
    batch_total_cents INTEGER NOT NULL,
    rule_set_version TEXT NOT NULL,
    approved_by TEXT NOT NULL,
    approved_at_utc TEXT NOT NULL,
    approval_status TEXT NOT NULL CHECK(approval_status IN ('APPROVED','REJECTED')),
    reason TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    evidence_hash TEXT NOT NULL UNIQUE CHECK(length(evidence_hash)=64)
);
CREATE TABLE g4_financial_approval_state (
    batch_id TEXT PRIMARY KEY REFERENCES g4_csv_materializations(batch_id),
    approval_id TEXT NOT NULL REFERENCES g4_financial_approval_events(approval_id),
    approval_status TEXT NOT NULL CHECK(approval_status IN ('APPROVED','REJECTED')),
    materialization_hash TEXT NOT NULL CHECK(length(materialization_hash)=64),
    derived_at_utc TEXT NOT NULL
);
CREATE TRIGGER g4_csv_materializations_no_update BEFORE UPDATE ON g4_csv_materializations
BEGIN SELECT RAISE(ABORT, 'G4 CSV materialization is immutable'); END;
CREATE TRIGGER g4_csv_materializations_no_delete BEFORE DELETE ON g4_csv_materializations
BEGIN SELECT RAISE(ABORT, 'G4 CSV materialization is immutable'); END;
CREATE TRIGGER g4_financial_approval_events_no_update BEFORE UPDATE ON g4_financial_approval_events
BEGIN SELECT RAISE(ABORT, 'G4 financial approval is immutable'); END;
CREATE TRIGGER g4_financial_approval_events_no_delete BEFORE DELETE ON g4_financial_approval_events
BEGIN SELECT RAISE(ABORT, 'G4 financial approval is immutable'); END;
CREATE TRIGGER g4_financial_approval_state_no_delete BEFORE DELETE ON g4_financial_approval_state
BEGIN SELECT RAISE(ABORT, 'G4 financial approval state is append-derived'); END;

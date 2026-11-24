CREATE TABLE g4_exception_receipts (
    workflow_id TEXT NOT NULL REFERENCES g4_exception_workflows(workflow_id),
    idempotency_key TEXT NOT NULL CHECK(length(idempotency_key)=64),
    submission_id TEXT NOT NULL UNIQUE,
    receipt_sha256 TEXT NOT NULL CHECK(length(receipt_sha256)=64),
    receipt_json TEXT NOT NULL,
    received_at_utc TEXT NOT NULL,
    sender_source TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    PRIMARY KEY(workflow_id,idempotency_key)
);
CREATE TRIGGER g4_exception_receipts_no_update BEFORE UPDATE ON g4_exception_receipts
BEGIN SELECT RAISE(ABORT, 'G4 exception receipt is immutable'); END;
CREATE TRIGGER g4_exception_receipts_no_delete BEFORE DELETE ON g4_exception_receipts
BEGIN SELECT RAISE(ABORT, 'G4 exception receipt is immutable'); END;

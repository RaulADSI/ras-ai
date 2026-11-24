CREATE TABLE review_incremental_batch_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    gate_id TEXT NOT NULL,
    submission_id TEXT NOT NULL REFERENCES review_jobs(submission_id),
    status TEXT NOT NULL CHECK(status IN ('INCREMENTAL_BATCH_PENDING_AUTHORIZATION','AUTHORIZED','PUBLISHED_INTERNAL')),
    allocation_ids_json TEXT NOT NULL,
    evidence_hash TEXT NOT NULL CHECK(length(evidence_hash) = 64),
    responsible TEXT NOT NULL,
    reason TEXT NOT NULL,
    batch_id TEXT REFERENCES export_batches(batch_id),
    result_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);
CREATE INDEX review_incremental_batch_events_gate ON review_incremental_batch_events(gate_id,event_id);
CREATE TRIGGER review_incremental_batch_events_no_update BEFORE UPDATE ON review_incremental_batch_events
BEGIN SELECT RAISE(ABORT, 'Incremental batch authorization evidence is immutable'); END;
CREATE TRIGGER review_incremental_batch_events_no_delete BEFORE DELETE ON review_incremental_batch_events
BEGIN SELECT RAISE(ABORT, 'Incremental batch authorization evidence is immutable'); END;

CREATE TABLE g4_resolution_submissions (
    submission_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL REFERENCES review_requests(request_id),
    freeze_sha256 TEXT NOT NULL CHECK(length(freeze_sha256)=64),
    request_version INTEGER NOT NULL,
    payload_hash TEXT NOT NULL CHECK(length(payload_hash)=64),
    operator TEXT NOT NULL,
    submitted_at TEXT NOT NULL,
    result_json TEXT NOT NULL
);
CREATE TABLE g4_resolution_decisions (
    decision_id TEXT PRIMARY KEY,
    submission_id TEXT NOT NULL REFERENCES g4_resolution_submissions(submission_id),
    request_id TEXT NOT NULL REFERENCES review_requests(request_id),
    transaction_id INTEGER NOT NULL REFERENCES transactions(id),
    provenance_hash TEXT NOT NULL CHECK(length(provenance_hash)=64),
    freeze_sha256 TEXT NOT NULL CHECK(length(freeze_sha256)=64),
    request_version INTEGER NOT NULL,
    decision TEXT NOT NULL CHECK(decision IN ('ASSIGN_PROPERTY','SPLIT','PENDING','EXCLUDED')),
    property_id TEXT REFERENCES review_properties(property_id),
    allocations_json TEXT NOT NULL,
    notes TEXT NOT NULL,
    operator TEXT NOT NULL,
    decided_at TEXT NOT NULL,
    UNIQUE(freeze_sha256,transaction_id)
);
CREATE TABLE g4_reprocess_requests (
    decision_id TEXT PRIMARY KEY REFERENCES g4_resolution_decisions(decision_id),
    status TEXT NOT NULL CHECK(status='QUEUED'),
    created_at TEXT NOT NULL
);
CREATE TRIGGER g4_resolution_decisions_no_update BEFORE UPDATE ON g4_resolution_decisions
BEGIN SELECT RAISE(ABORT, 'G4 decision is immutable'); END;
CREATE TRIGGER g4_resolution_decisions_no_delete BEFORE DELETE ON g4_resolution_decisions
BEGIN SELECT RAISE(ABORT, 'G4 decision is immutable'); END;
CREATE TRIGGER g4_resolution_submissions_no_update BEFORE UPDATE ON g4_resolution_submissions
BEGIN SELECT RAISE(ABORT, 'G4 submission is immutable'); END;
CREATE TRIGGER g4_resolution_submissions_no_delete BEFORE DELETE ON g4_resolution_submissions
BEGIN SELECT RAISE(ABORT, 'G4 submission is immutable'); END;

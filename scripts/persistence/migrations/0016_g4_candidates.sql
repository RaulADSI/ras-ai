CREATE TABLE g4_allocation_candidates (
    candidate_id TEXT PRIMARY KEY,
    decision_id TEXT NOT NULL UNIQUE REFERENCES g4_resolution_decisions(decision_id),
    request_id TEXT NOT NULL REFERENCES review_requests(request_id),
    transaction_id INTEGER NOT NULL REFERENCES transactions(id),
    freeze_sha256 TEXT NOT NULL CHECK(length(freeze_sha256)=64),
    candidate_hash TEXT NOT NULL CHECK(length(candidate_hash)=64),
    candidate_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TRIGGER g4_candidate_no_update BEFORE UPDATE ON g4_allocation_candidates
BEGIN SELECT RAISE(ABORT, 'G4 candidate is immutable'); END;
CREATE TRIGGER g4_candidate_no_delete BEFORE DELETE ON g4_allocation_candidates
BEGIN SELECT RAISE(ABORT, 'G4 candidate is immutable'); END;

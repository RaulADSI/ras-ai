CREATE TABLE review_gl_resolutions (
    resolution_id TEXT PRIMARY KEY,
    allocation_id INTEGER NOT NULL REFERENCES allocations(id),
    decision_id TEXT NOT NULL REFERENCES client_decisions(decision_id),
    input_hash TEXT NOT NULL,
    gl_source TEXT NOT NULL,
    gl_account TEXT,
    evidence_json TEXT NOT NULL,
    result_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(allocation_id,input_hash)
);
CREATE TRIGGER review_gl_resolution_no_update BEFORE UPDATE ON review_gl_resolutions
BEGIN SELECT RAISE(ABORT, 'GL resolution evidence is immutable'); END;
CREATE TRIGGER review_gl_resolution_no_delete BEFORE DELETE ON review_gl_resolutions
BEGIN SELECT RAISE(ABORT, 'GL resolution evidence is immutable'); END;

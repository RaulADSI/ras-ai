CREATE TABLE g4_financial_gate_results (
    gate_result_id TEXT PRIMARY KEY,
    candidate_id TEXT NOT NULL UNIQUE REFERENCES g4_allocation_candidates(candidate_id),
    candidate_hash TEXT NOT NULL CHECK(length(candidate_hash)=64),
    rules_version TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK(outcome IN ('READY_TO_IMPORT','REVIEW_REQUIRED','EXCLUDED')),
    reason_codes_json TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    evidence_hash TEXT NOT NULL CHECK(length(evidence_hash)=64),
    evaluated_at TEXT NOT NULL
);
CREATE TRIGGER g4_gate_result_no_update BEFORE UPDATE ON g4_financial_gate_results
BEGIN SELECT RAISE(ABORT, 'G4 gate result is immutable'); END;
CREATE TRIGGER g4_gate_result_no_delete BEFORE DELETE ON g4_financial_gate_results
BEGIN SELECT RAISE(ABORT, 'G4 gate result is immutable'); END;

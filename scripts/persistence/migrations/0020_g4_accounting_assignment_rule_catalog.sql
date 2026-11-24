CREATE TABLE g4_accounting_assignment_rules (
    rule_id TEXT NOT NULL,
    rule_version INTEGER NOT NULL CHECK(rule_version > 0),
    status TEXT NOT NULL CHECK(status IN ('ACTIVE','RETIRED')),
    effective_from_utc TEXT NOT NULL,
    effective_to_utc TEXT,
    match_json TEXT NOT NULL,
    assignment_json TEXT NOT NULL,
    evidence_requirements_json TEXT NOT NULL,
    approval_authority TEXT NOT NULL,
    approved_by TEXT NOT NULL,
    approved_at_utc TEXT NOT NULL,
    approval_reference TEXT NOT NULL,
    approval_evidence_sha256 TEXT NOT NULL CHECK(length(approval_evidence_sha256)=64),
    content_json TEXT NOT NULL,
    content_hash TEXT NOT NULL CHECK(length(content_hash)=64),
    PRIMARY KEY(rule_id,rule_version)
);
CREATE TABLE g4_accounting_assignment_rule_withdrawals (
    withdrawal_id TEXT PRIMARY KEY,
    rule_id TEXT NOT NULL,
    rule_version INTEGER NOT NULL,
    withdrawn_by TEXT NOT NULL,
    withdrawn_at_utc TEXT NOT NULL,
    reason TEXT NOT NULL,
    approval_reference TEXT NOT NULL,
    evidence_sha256 TEXT NOT NULL CHECK(length(evidence_sha256)=64),
    FOREIGN KEY(rule_id,rule_version) REFERENCES g4_accounting_assignment_rules(rule_id,rule_version),
    UNIQUE(rule_id,rule_version)
);
CREATE TABLE g4_accounting_rule_evaluations (
    evaluation_id TEXT PRIMARY KEY,
    transaction_id INTEGER NOT NULL REFERENCES transactions(id),
    provenance_hash TEXT NOT NULL CHECK(length(provenance_hash)=64),
    catalog_hash TEXT NOT NULL CHECK(length(catalog_hash)=64),
    outcome TEXT NOT NULL CHECK(outcome IN ('AUTO_CLASSIFIED','REVIEW_REQUIRED')),
    rule_id TEXT,
    rule_version INTEGER,
    rule_content_hash TEXT,
    assignment_json TEXT NOT NULL,
    reason_codes_json TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    evidence_hash TEXT NOT NULL CHECK(length(evidence_hash)=64),
    evaluated_at_utc TEXT NOT NULL,
    FOREIGN KEY(rule_id,rule_version) REFERENCES g4_accounting_assignment_rules(rule_id,rule_version),
    UNIQUE(transaction_id,provenance_hash,catalog_hash)
);
CREATE TRIGGER g4_accounting_assignment_rules_no_update BEFORE UPDATE ON g4_accounting_assignment_rules
BEGIN SELECT RAISE(ABORT, 'G4 accounting assignment rule is immutable'); END;
CREATE TRIGGER g4_accounting_assignment_rules_no_delete BEFORE DELETE ON g4_accounting_assignment_rules
BEGIN SELECT RAISE(ABORT, 'G4 accounting assignment rule is immutable'); END;
CREATE TRIGGER g4_accounting_assignment_rule_withdrawals_no_update BEFORE UPDATE ON g4_accounting_assignment_rule_withdrawals
BEGIN SELECT RAISE(ABORT, 'G4 accounting assignment rule withdrawal is immutable'); END;
CREATE TRIGGER g4_accounting_assignment_rule_withdrawals_no_delete BEFORE DELETE ON g4_accounting_assignment_rule_withdrawals
BEGIN SELECT RAISE(ABORT, 'G4 accounting assignment rule withdrawal is immutable'); END;
CREATE TRIGGER g4_accounting_rule_evaluations_no_update BEFORE UPDATE ON g4_accounting_rule_evaluations
BEGIN SELECT RAISE(ABORT, 'G4 accounting rule evaluation is immutable'); END;
CREATE TRIGGER g4_accounting_rule_evaluations_no_delete BEFORE DELETE ON g4_accounting_rule_evaluations
BEGIN SELECT RAISE(ABORT, 'G4 accounting rule evaluation is immutable'); END;

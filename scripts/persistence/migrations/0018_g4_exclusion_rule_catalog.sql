CREATE TABLE g4_exclusion_rules (
    rule_id TEXT NOT NULL,
    rule_version INTEGER NOT NULL CHECK(rule_version > 0),
    status TEXT NOT NULL CHECK(status IN ('ACTIVE','RETIRED')),
    effective_from_utc TEXT NOT NULL,
    effective_to_utc TEXT,
    criterion TEXT NOT NULL,
    scope TEXT NOT NULL,
    predicate TEXT NOT NULL,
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
CREATE TABLE g4_exclusion_rule_withdrawals (
    withdrawal_id TEXT PRIMARY KEY,
    rule_id TEXT NOT NULL,
    rule_version INTEGER NOT NULL,
    withdrawn_by TEXT NOT NULL,
    withdrawn_at_utc TEXT NOT NULL,
    reason TEXT NOT NULL,
    approval_reference TEXT NOT NULL,
    evidence_sha256 TEXT NOT NULL CHECK(length(evidence_sha256)=64),
    FOREIGN KEY(rule_id,rule_version) REFERENCES g4_exclusion_rules(rule_id,rule_version),
    UNIQUE(rule_id,rule_version)
);
CREATE TABLE g4_frozen_statement_scopes (
    scope_id TEXT PRIMARY KEY,
    reconciliation_freeze_sha256 TEXT NOT NULL CHECK(length(reconciliation_freeze_sha256)=64),
    statement_id TEXT NOT NULL,
    statement_manifest_sha256 TEXT NOT NULL CHECK(length(statement_manifest_sha256)=64),
    complete_verification_status TEXT NOT NULL CHECK(complete_verification_status='COMPLETE_VERIFIED'),
    completeness_evidence_sha256 TEXT NOT NULL CHECK(length(completeness_evidence_sha256)=64),
    transaction_identities_json TEXT NOT NULL,
    scope_hash TEXT NOT NULL CHECK(length(scope_hash)=64),
    evidence_reference TEXT NOT NULL,
    registered_by TEXT NOT NULL,
    registered_at_utc TEXT NOT NULL,
    UNIQUE(reconciliation_freeze_sha256,statement_id)
);
CREATE TABLE g4_exclusion_evidence (
    decision_id TEXT PRIMARY KEY REFERENCES g4_resolution_decisions(decision_id),
    rule_id TEXT NOT NULL,
    rule_version INTEGER NOT NULL,
    rule_content_hash TEXT NOT NULL CHECK(length(rule_content_hash)=64),
    scope_id TEXT NOT NULL REFERENCES g4_frozen_statement_scopes(scope_id),
    statement_id TEXT NOT NULL,
    statement_manifest_sha256 TEXT NOT NULL CHECK(length(statement_manifest_sha256)=64),
    transaction_id INTEGER NOT NULL REFERENCES transactions(id),
    provenance_hash TEXT NOT NULL CHECK(length(provenance_hash)=64),
    freeze_sha256 TEXT NOT NULL CHECK(length(freeze_sha256)=64),
    evidence_json TEXT NOT NULL,
    evidence_hash TEXT NOT NULL CHECK(length(evidence_hash)=64),
    recorded_at_utc TEXT NOT NULL,
    FOREIGN KEY(rule_id,rule_version) REFERENCES g4_exclusion_rules(rule_id,rule_version)
);
CREATE TRIGGER g4_exclusion_rules_no_update BEFORE UPDATE ON g4_exclusion_rules
BEGIN SELECT RAISE(ABORT, 'G4 exclusion rule is immutable'); END;
CREATE TRIGGER g4_exclusion_rules_no_delete BEFORE DELETE ON g4_exclusion_rules
BEGIN SELECT RAISE(ABORT, 'G4 exclusion rule is immutable'); END;
CREATE TRIGGER g4_exclusion_withdrawals_no_update BEFORE UPDATE ON g4_exclusion_rule_withdrawals
BEGIN SELECT RAISE(ABORT, 'G4 exclusion withdrawal is immutable'); END;
CREATE TRIGGER g4_exclusion_withdrawals_no_delete BEFORE DELETE ON g4_exclusion_rule_withdrawals
BEGIN SELECT RAISE(ABORT, 'G4 exclusion withdrawal is immutable'); END;
CREATE TRIGGER g4_statement_scopes_no_update BEFORE UPDATE ON g4_frozen_statement_scopes
BEGIN SELECT RAISE(ABORT, 'G4 frozen statement scope is immutable'); END;
CREATE TRIGGER g4_statement_scopes_no_delete BEFORE DELETE ON g4_frozen_statement_scopes
BEGIN SELECT RAISE(ABORT, 'G4 frozen statement scope is immutable'); END;
CREATE TRIGGER g4_exclusion_evidence_no_update BEFORE UPDATE ON g4_exclusion_evidence
BEGIN SELECT RAISE(ABORT, 'G4 exclusion evidence is immutable'); END;
CREATE TRIGGER g4_exclusion_evidence_no_delete BEFORE DELETE ON g4_exclusion_evidence
BEGIN SELECT RAISE(ABORT, 'G4 exclusion evidence is immutable'); END;
INSERT INTO g4_exclusion_rules(rule_id,rule_version,status,effective_from_utc,effective_to_utc,criterion,scope,predicate,evidence_requirements_json,approval_authority,approved_by,approved_at_utc,approval_reference,approval_evidence_sha256,content_json,content_hash) VALUES ('AMEX_OUTSIDE_FROZEN_STATEMENT',1,'ACTIVE','2026-10-16T21:08:10Z',NULL,'A transaction may be EXCLUDED only when complete, verifiable evidence proves that its stable transaction identity and provenance are outside the frozen AMEX statement that defines this reconciliation scope.','AMEX reconciliation executions linked to a registered complete frozen statement scope.','The decision freeze, transaction_id and provenance_hash match a registered COMPLETE_VERIFIED statement scope; the transaction_id is absent from that scope''s immutable transaction list; and the rule is active, effective and not withdrawn.','["frozen statement identifier and SHA-256","stable transaction identifier and provenance hash","complete-verification evidence and SHA-256","rule identity, version and content hash","immutable decision, UTC timestamp and responsible operator"]','Accounting Rentify','Melissa Ramos Barragan','2026-10-16T21:08:10Z','audit/amex_e2e_20260923/g4/exclusion_rules/AMEX_OUTSIDE_FROZEN_STATEMENT_v1.approval.json','4776740790f8d6a4ce9bf644b9e7f0bfa7ae4f806e7e4859a0f374678beebdf7','{"criterion":"A transaction may be EXCLUDED only when complete, verifiable evidence proves that its stable transaction identity and provenance are outside the frozen AMEX statement that defines this reconciliation scope.","effective_from_utc":"2026-10-16T21:08:10Z","effective_to_utc":null,"evidence_requirements":["frozen statement identifier and SHA-256","stable transaction identifier and provenance hash","complete-verification evidence and SHA-256","rule identity, version and content hash","immutable decision, UTC timestamp and responsible operator"],"failure_mode":"REVIEW_REQUIRED when evidence is missing, contradictory, incomplete, stale, or cannot prove the transaction is outside the frozen statement.","predicate":"The decision freeze, transaction_id and provenance_hash match a registered COMPLETE_VERIFIED statement scope; the transaction_id is absent from that scope''s immutable transaction list; and the rule is active, effective and not withdrawn.","rule_id":"AMEX_OUTSIDE_FROZEN_STATEMENT","rule_version":1,"scope":"AMEX reconciliation executions linked to a registered complete frozen statement scope.","status":"ACTIVE","withdrawal":"Withdrawal prevents future use only and preserves historical decisions and evidence."}','afc6b8bc47ca0054cacc4ae23d6328cd0140aded9934718e027b20cff1a35e28');

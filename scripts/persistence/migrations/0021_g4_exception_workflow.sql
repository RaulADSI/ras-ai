CREATE TABLE g4_exception_cases (
    case_id TEXT PRIMARY KEY,
    statement_sha256 TEXT NOT NULL CHECK(length(statement_sha256)=64),
    transaction_id INTEGER NOT NULL REFERENCES transactions(id),
    provenance_hash TEXT NOT NULL CHECK(length(provenance_hash)=64),
    category TEXT NOT NULL,
    amount_cents INTEGER NOT NULL CHECK(typeof(amount_cents)='integer'),
    currency TEXT NOT NULL,
    detected_at_utc TEXT NOT NULL,
    UNIQUE(statement_sha256,transaction_id,category)
);
CREATE TABLE g4_exception_case_evidence (
    case_id TEXT NOT NULL REFERENCES g4_exception_cases(case_id),
    evidence_hash TEXT NOT NULL CHECK(length(evidence_hash)=64),
    evidence_json TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    PRIMARY KEY(case_id,evidence_hash)
);
CREATE TABLE g4_exception_workflows (
    workflow_id TEXT PRIMARY KEY,
    statement_sha256 TEXT NOT NULL CHECK(length(statement_sha256)=64),
    appfolio_sha256 TEXT NOT NULL CHECK(length(appfolio_sha256)=64),
    catalog_hash TEXT NOT NULL CHECK(length(catalog_hash)=64),
    recipient TEXT NOT NULL,
    form_url TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    UNIQUE(statement_sha256,appfolio_sha256,catalog_hash,recipient)
);
CREATE TABLE g4_exception_workflow_cases (
    workflow_id TEXT NOT NULL REFERENCES g4_exception_workflows(workflow_id),
    case_id TEXT NOT NULL REFERENCES g4_exception_cases(case_id),
    PRIMARY KEY(workflow_id,case_id)
);
CREATE TABLE g4_exception_notification_deliveries (
    workflow_id TEXT PRIMARY KEY REFERENCES g4_exception_workflows(workflow_id),
    status TEXT NOT NULL CHECK(status IN ('QUEUED','SENDING','SENT','UNCERTAIN')),
    attempts INTEGER NOT NULL DEFAULT 0,
    provider_reference TEXT,
    last_error_type TEXT,
    updated_at_utc TEXT NOT NULL
);
CREATE TABLE g4_exception_notification_events (
    event_id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES g4_exception_workflows(workflow_id),
    event_type TEXT NOT NULL CHECK(event_type IN ('QUEUED','SENDING','SENT','UNCERTAIN')),
    details_json TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL
);
CREATE TRIGGER g4_exception_cases_no_update BEFORE UPDATE ON g4_exception_cases
BEGIN SELECT RAISE(ABORT, 'G4 exception case is immutable'); END;
CREATE TRIGGER g4_exception_cases_no_delete BEFORE DELETE ON g4_exception_cases
BEGIN SELECT RAISE(ABORT, 'G4 exception case is immutable'); END;
CREATE TRIGGER g4_exception_case_evidence_no_update BEFORE UPDATE ON g4_exception_case_evidence
BEGIN SELECT RAISE(ABORT, 'G4 exception evidence is immutable'); END;
CREATE TRIGGER g4_exception_case_evidence_no_delete BEFORE DELETE ON g4_exception_case_evidence
BEGIN SELECT RAISE(ABORT, 'G4 exception evidence is immutable'); END;
CREATE TRIGGER g4_exception_workflows_no_update BEFORE UPDATE ON g4_exception_workflows
BEGIN SELECT RAISE(ABORT, 'G4 exception workflow is immutable'); END;
CREATE TRIGGER g4_exception_workflows_no_delete BEFORE DELETE ON g4_exception_workflows
BEGIN SELECT RAISE(ABORT, 'G4 exception workflow is immutable'); END;
CREATE TRIGGER g4_exception_workflow_cases_no_update BEFORE UPDATE ON g4_exception_workflow_cases
BEGIN SELECT RAISE(ABORT, 'G4 exception workflow case is immutable'); END;
CREATE TRIGGER g4_exception_workflow_cases_no_delete BEFORE DELETE ON g4_exception_workflow_cases
BEGIN SELECT RAISE(ABORT, 'G4 exception workflow case is immutable'); END;
CREATE TRIGGER g4_exception_notification_events_no_update BEFORE UPDATE ON g4_exception_notification_events
BEGIN SELECT RAISE(ABORT, 'G4 exception notification event is immutable'); END;
CREATE TRIGGER g4_exception_notification_events_no_delete BEFORE DELETE ON g4_exception_notification_events
BEGIN SELECT RAISE(ABORT, 'G4 exception notification event is immutable'); END;

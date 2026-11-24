CREATE TABLE review_properties (
    property_id TEXT PRIMARY KEY,
    company TEXT NOT NULL,
    name TEXT NOT NULL,
    accounting_code TEXT NOT NULL,
    active INTEGER NOT NULL CHECK(active IN (0,1)),
    UNIQUE(company, accounting_code)
);
CREATE TABLE review_requests (
    request_id TEXT PRIMARY KEY,
    creation_key TEXT NOT NULL UNIQUE,
    creation_hash TEXT NOT NULL,
    company TEXT NOT NULL,
    currency TEXT NOT NULL,
    recipient TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('DRAFT','SENT','PARTIALLY_SUBMITTED','SUBMITTED','CLOSED','EXPIRED','REVOKED')),
    version INTEGER NOT NULL DEFAULT 1,
    token_version INTEGER NOT NULL DEFAULT 1,
    transaction_count INTEGER NOT NULL,
    total_cents INTEGER NOT NULL CHECK(typeof(total_cents)='integer'),
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    sent_at TEXT,
    submitted_at TEXT,
    closed_at TEXT
);
CREATE TABLE review_items (
    item_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL REFERENCES review_requests(request_id),
    transaction_id INTEGER NOT NULL REFERENCES transactions(id),
    review_type TEXT NOT NULL CHECK(review_type IN ('UNRESOLVED_PROPERTY','SPLIT_REQUIRED')),
    snapshot_json TEXT NOT NULL,
    context_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','ACCEPTED','PROCESSED')),
    UNIQUE(request_id, transaction_id),
    UNIQUE(item_id, request_id, transaction_id)
);
CREATE TABLE review_submissions (
    submission_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL REFERENCES review_requests(request_id),
    payload_hash TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    submitted_by_json TEXT NOT NULL,
    submitted_at TEXT NOT NULL,
    result_json TEXT NOT NULL,
    UNIQUE(submission_id, request_id)
);
CREATE TABLE client_decisions (
    decision_id TEXT PRIMARY KEY,
    submission_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    transaction_id INTEGER NOT NULL,
    decision TEXT NOT NULL CHECK(decision IN ('ASSIGN_PROPERTY','SPLIT','PENDING')),
    property_id TEXT REFERENCES review_properties(property_id),
    allocations_json TEXT NOT NULL,
    notes TEXT NOT NULL,
    submitted_by_json TEXT NOT NULL,
    submitted_at TEXT NOT NULL,
    source TEXT NOT NULL CHECK(source='CLIENT_FORM'),
    FOREIGN KEY(submission_id,request_id) REFERENCES review_submissions(submission_id,request_id),
    FOREIGN KEY(item_id,request_id,transaction_id) REFERENCES review_items(item_id,request_id,transaction_id),
    UNIQUE(submission_id,item_id)
);
CREATE TABLE review_jobs (
    submission_id TEXT PRIMARY KEY REFERENCES review_submissions(submission_id),
    status TEXT NOT NULL CHECK(status IN ('QUEUED','SUCCEEDED','FAILED')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    completed_at TEXT
);
CREATE TABLE review_decision_allocations (
    decision_id TEXT NOT NULL REFERENCES client_decisions(decision_id),
    allocation_id INTEGER NOT NULL REFERENCES allocations(id),
    property_id TEXT NOT NULL REFERENCES review_properties(property_id),
    amount_cents INTEGER NOT NULL CHECK(typeof(amount_cents)='integer' AND amount_cents!=0),
    PRIMARY KEY(decision_id, allocation_id)
);
CREATE TABLE review_deliveries (
    request_id TEXT PRIMARY KEY REFERENCES review_requests(request_id),
    status TEXT NOT NULL CHECK(status IN ('QUEUED','SENDING','SENT','FAILED','UNCERTAIN')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    provider_reference TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE review_sessions (
    session_hash TEXT PRIMARY KEY,
    request_id TEXT NOT NULL REFERENCES review_requests(request_id),
    token_version INTEGER NOT NULL,
    csrf_hash TEXT NOT NULL,
    expires_at TEXT NOT NULL
);
CREATE TABLE review_rate_limits (
    bucket TEXT PRIMARY KEY,
    window INTEGER NOT NULL,
    attempts INTEGER NOT NULL
);
CREATE TRIGGER review_submission_no_update BEFORE UPDATE ON review_submissions
BEGIN SELECT RAISE(ABORT, 'Submission inmutable'); END;
CREATE TRIGGER review_submission_no_delete BEFORE DELETE ON review_submissions
BEGIN SELECT RAISE(ABORT, 'Submission inmutable'); END;
CREATE TRIGGER client_decision_no_update BEFORE UPDATE ON client_decisions
BEGIN SELECT RAISE(ABORT, 'Decision inmutable'); END;
CREATE TRIGGER client_decision_no_delete BEFORE DELETE ON client_decisions
BEGIN SELECT RAISE(ABORT, 'Decision inmutable'); END;
CREATE TRIGGER review_allocation_no_update BEFORE UPDATE ON review_decision_allocations
BEGIN SELECT RAISE(ABORT, 'Decision allocation inmutable'); END;
CREATE TRIGGER review_allocation_no_delete BEFORE DELETE ON review_decision_allocations
BEGIN SELECT RAISE(ABORT, 'Decision allocation inmutable'); END;
CREATE TRIGGER review_item_snapshot_no_update BEFORE UPDATE OF request_id,transaction_id,review_type,snapshot_json,context_json ON review_items
BEGIN SELECT RAISE(ABORT, 'Review snapshot inmutable'); END;
CREATE TRIGGER review_property_identity_no_update BEFORE UPDATE OF property_id,company,accounting_code ON review_properties
BEGIN SELECT RAISE(ABORT, 'Property identity inmutable'); END;

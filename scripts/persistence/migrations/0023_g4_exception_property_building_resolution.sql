CREATE TABLE g4_exception_building_catalog_versions (
    catalog_id TEXT NOT NULL,
    catalog_version INTEGER NOT NULL CHECK(catalog_version > 0),
    status TEXT NOT NULL CHECK(status IN ('ACTIVE','RETIRED')),
    effective_from_utc TEXT NOT NULL,
    effective_to_utc TEXT,
    approval_authority TEXT NOT NULL,
    approved_by TEXT NOT NULL,
    approved_at_utc TEXT NOT NULL,
    approval_reference TEXT NOT NULL,
    approval_evidence_sha256 TEXT NOT NULL CHECK(length(approval_evidence_sha256)=64),
    content_json TEXT NOT NULL,
    content_hash TEXT NOT NULL CHECK(length(content_hash)=64),
    PRIMARY KEY(catalog_id,catalog_version)
);
CREATE TABLE g4_exception_building_catalog_entries (
    catalog_id TEXT NOT NULL,
    catalog_version INTEGER NOT NULL,
    property_id TEXT NOT NULL,
    property_name TEXT NOT NULL,
    building_id TEXT NOT NULL,
    building_name TEXT NOT NULL,
    PRIMARY KEY(catalog_id,catalog_version,property_id,building_id),
    FOREIGN KEY(catalog_id,catalog_version) REFERENCES g4_exception_building_catalog_versions(catalog_id,catalog_version)
);
CREATE TABLE g4_exception_building_resolutions (
    resolution_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL REFERENCES g4_exception_workflows(workflow_id),
    case_id TEXT NOT NULL REFERENCES g4_exception_cases(case_id),
    transaction_id INTEGER NOT NULL REFERENCES transactions(id),
    property_id TEXT NOT NULL,
    building_id TEXT NOT NULL,
    original_amount_cents INTEGER NOT NULL CHECK(typeof(original_amount_cents)='integer'),
    allocated_amount_cents INTEGER NOT NULL CHECK(typeof(allocated_amount_cents)='integer'),
    resolution_method TEXT NOT NULL CHECK(resolution_method IN ('BUILDING_SELECTED','EQUAL_BUILDING_DISTRIBUTION')),
    catalog_id TEXT NOT NULL,
    catalog_version INTEGER NOT NULL,
    catalog_content_hash TEXT NOT NULL CHECK(length(catalog_content_hash)=64),
    response_hash TEXT NOT NULL CHECK(length(response_hash)=64),
    evidence_json TEXT NOT NULL,
    evidence_hash TEXT NOT NULL CHECK(length(evidence_hash)=64),
    recorded_at_utc TEXT NOT NULL,
    PRIMARY KEY(resolution_id,building_id),
    FOREIGN KEY(catalog_id,catalog_version) REFERENCES g4_exception_building_catalog_versions(catalog_id,catalog_version)
);
CREATE TRIGGER g4_exception_building_catalog_versions_no_update BEFORE UPDATE ON g4_exception_building_catalog_versions
BEGIN SELECT RAISE(ABORT, 'G4 exception building catalog is immutable'); END;
CREATE TRIGGER g4_exception_building_catalog_versions_no_delete BEFORE DELETE ON g4_exception_building_catalog_versions
BEGIN SELECT RAISE(ABORT, 'G4 exception building catalog is immutable'); END;
CREATE TRIGGER g4_exception_building_catalog_entries_no_update BEFORE UPDATE ON g4_exception_building_catalog_entries
BEGIN SELECT RAISE(ABORT, 'G4 exception building catalog entry is immutable'); END;
CREATE TRIGGER g4_exception_building_catalog_entries_no_delete BEFORE DELETE ON g4_exception_building_catalog_entries
BEGIN SELECT RAISE(ABORT, 'G4 exception building catalog entry is immutable'); END;
CREATE TRIGGER g4_exception_building_resolutions_no_update BEFORE UPDATE ON g4_exception_building_resolutions
BEGIN SELECT RAISE(ABORT, 'G4 exception building resolution is immutable'); END;
CREATE TRIGGER g4_exception_building_resolutions_no_delete BEFORE DELETE ON g4_exception_building_resolutions
BEGIN SELECT RAISE(ABORT, 'G4 exception building resolution is immutable'); END;

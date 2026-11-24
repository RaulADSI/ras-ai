CREATE TABLE review_incremental_requests (
    request_id TEXT PRIMARY KEY REFERENCES review_requests(request_id),
    source_request_id TEXT NOT NULL REFERENCES review_requests(request_id),
    manifest_version INTEGER NOT NULL CHECK(manifest_version = 1),
    manifest_sha256 TEXT NOT NULL CHECK(length(manifest_sha256) = 64),
    item_count INTEGER NOT NULL CHECK(item_count > 0),
    created_at TEXT NOT NULL,
    UNIQUE(source_request_id, manifest_sha256)
);

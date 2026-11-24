"""Create one linked, unsent review request from a frozen incremental manifest."""
import argparse
import hashlib
import html
import json
import sqlite3
import uuid
from pathlib import Path

from scripts.persistence.ledger import connect
from scripts.persistence.migrate import migrate
from scripts.review.incremental_manifest import read_json, verify
from scripts.review.service import ReviewService, encoded


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def create(database, manifest_path, output_dir):
    manifest = read_json(manifest_path)
    verify(manifest)
    output_dir = Path(output_dir)
    if output_dir.exists():
        raise FileExistsError("Incremental request evidence directory already exists")
    conn = connect(database)
    service = ReviewService(conn)
    try:
        with service.ledger._atomic():
            source_id = manifest["source_request_id"]
            source = service.active(source_id)
            rows = []
            for item in manifest["items"]:
                row = conn.execute("""SELECT item_id,status,snapshot_json,context_json FROM review_items
                                      WHERE request_id=? AND transaction_id=?""",
                                   (source_id, item["transaction_id"])).fetchone()
                provenance = conn.execute("SELECT provenance_hash FROM transaction_provenance WHERE transaction_id=?",
                                          (item["transaction_id"],)).fetchone()
                if not row or row[1] != "PENDING" or not provenance or provenance[0] != item["provenance_hash"]:
                    raise ValueError("Incremental manifest is stale")
                if digest(row[2]) != item["snapshot_sha256"]:
                    raise ValueError("Incremental manifest snapshot differs from ledger")
                if service.snapshot(item["transaction_id"]) != row[2]:
                    raise ValueError("Transaction changed since incremental manifest freeze")
                rows.append((item, row))
            request_id, now = uuid.uuid4().hex, service.now()
            total = sum(item["amount_cents"] for item, _ in rows)
            creation_key = "incremental:" + source_id + ":" + manifest["manifest_sha256"]
            conn.execute("""INSERT INTO review_requests(request_id,creation_key,creation_hash,company,currency,recipient,status,transaction_count,total_cents,created_at,expires_at)
                            VALUES (?,?,?,?,?,?, 'DRAFT',?,?,?,?)""",
                         (request_id, creation_key, manifest["manifest_sha256"], source["company"], source["currency"],
                          source["recipient"], len(rows), total, now, source["expires_at"]))
            for item, row in rows:
                conn.execute("INSERT INTO review_items(item_id,request_id,transaction_id,review_type,snapshot_json,context_json) VALUES (?,?,?,?,?,?)",
                             (uuid.uuid4().hex, request_id, item["transaction_id"], "UNRESOLVED_PROPERTY", row[2], row[3]))
            conn.execute("INSERT INTO review_deliveries(request_id,status,updated_at) VALUES (?,'QUEUED',?)", (request_id, now))
            conn.execute("INSERT INTO review_incremental_requests VALUES (?,?,?,?,?,?)",
                         (request_id, source_id, manifest["schema_version"], manifest["manifest_sha256"], len(rows), now))
            service.ledger._audit("INCREMENTAL_REVIEW_REQUEST_CREATED", dict(request_id=request_id, source_request_id=source_id,
                                 manifest_sha256=manifest["manifest_sha256"], transaction_ids=[x[0]["transaction_id"] for x in rows]))
            request_items = []
            for item, _ in rows:
                new_item_id = conn.execute("SELECT item_id FROM review_items WHERE request_id=? AND transaction_id=?",
                                           (request_id, item["transaction_id"])).fetchone()[0]
                request_items.append(dict(transaction_id=item["transaction_id"], item_id=new_item_id,
                                          historical_provenance=item["provenance_hash"], source_row=item["source_row"],
                                          amount_cents=item["amount_cents"], company=item["company"]))
    finally:
        conn.close()
    output_dir.mkdir(parents=True)
    contract = dict(schema_version=1, request_id=request_id, source_request_id=manifest["source_request_id"],
                    incremental_manifest_sha256=manifest["manifest_sha256"], items=request_items)
    (output_dir / "request_manifest.json").write_text(json.dumps(contract, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    properties = read_json("audit/amex_e2e_20260923/review_manifest.json")["catalog"]["properties"]
    options = "".join('<option value="%s">%s</option>' % (html.escape(x["accounting_code"], quote=True), html.escape(x["name"])) for x in properties if x["active"])
    body = "\n".join('<tr data-id="%s" data-cents="%s"><td>%s</td><td>%s</td><td><select><option value="">Pending</option>%s</select></td><td><input></td></tr>' %
                       (x["historical_provenance"], x["amount_cents"], x["source_row"], x["amount_cents"], options) for x in request_items)
    page = '<!doctype html><meta charset="utf-8"><title>Incremental Property Review</title><h1>29 pending property assignments</h1><p>Request %s. Do not submit until deployed with the Apps Script receipt bridge.</p><table><thead><tr><th>Row</th><th>Cents</th><th>Property</th><th>Notes</th></tr></thead><tbody>%s</tbody></table>' % (request_id, body)
    (output_dir / "incremental_form.html").write_text(page, encoding="utf-8")
    return dict(request_id=request_id, source_request_id=manifest["source_request_id"], item_count=len(request_items),
                transaction_62_included=any(x["transaction_id"] == 62 for x in request_items), status="DRAFT",
                manifest_sha256=manifest["manifest_sha256"])


def render_form(database, request_manifest_path, output):
    """Render the local, deployable 29-row UI; it never writes the ledger."""
    contract = read_json(request_manifest_path)
    request_id = contract["request_id"]
    conn = sqlite3.connect(Path(database).resolve().as_uri() + '?mode=ro', uri=True)
    try:
        visible = []
        for item in contract["items"]:
            raw = conn.execute('SELECT snapshot_json,context_json FROM review_items WHERE request_id=? AND transaction_id=?',
                               (request_id, item["transaction_id"])).fetchone()
            if raw is None: raise ValueError('Request item unavailable')
            snapshot, context = json.loads(raw[0]), json.loads(raw[1])
            tx = snapshot["transaction"]
            merchant = context.get("merchant_original")
            if not isinstance(merchant, str) or not merchant.strip():
                raise ValueError('Authorized snapshot lacks visible merchant/context')
            visible.append(dict(transaction_id=item["transaction_id"], date=tx[6], merchant=merchant,
                                amount_cents=item["amount_cents"], source_row=item["source_row"]))
    finally:
        conn.close()
    properties = read_json('audit/amex_e2e_20260923/review_manifest.json')["catalog"]["properties"]
    options = ''.join('<option value="%s">%s</option>' % (html.escape(x['accounting_code'], quote=True), html.escape(x['name'])) for x in properties if x['active'])
    rows = ''.join('<tr><td>AMEX row %s · transaction %s</td><td>%s</td><td>%s</td><td>%s</td><td><select><option value="">Pending</option>%s</select></td><td><input></td></tr>' %
                   (x['source_row'], x['transaction_id'], html.escape(str(x['date'])), html.escape(x['merchant']), '$%d.%02d' % divmod(abs(x['amount_cents']),100), options) for x in visible)
    page = '''<!doctype html><meta charset="utf-8"><title>Incremental Property Review</title>
<h1>29 pending property assignments</h1><p>Request %s. Submit only property selections and notes.</p>
<table><thead><tr><th>Reference</th><th>Date</th><th>Merchant / context</th><th>Amount</th><th>Property</th><th>Notes</th></tr></thead><tbody>%s</tbody></table><button id="submit">Save responses</button><pre id="result"></pre>
<script>document.querySelector('#submit').onclick=()=>{const b=document.querySelector('#submit');const choices=[...document.querySelectorAll('tbody tr')].map(r=>({property:r.querySelector('select').value,notes:r.querySelector('input').value}));b.disabled=true;google.script.run.withSuccessHandler(x=>{b.disabled=false;document.querySelector('#result').textContent=x.success?'Receipt saved: '+x.submission_id:'Rejected: '+x.error_code;}).withFailureHandler(()=>{b.disabled=false;document.querySelector('#result').textContent='Transport error';}).procesarFormularioIncremental(choices);};</script>''' % (request_id, rows)
    Path(output).write_text(page, encoding='utf-8')
    return dict(request_id=request_id, rows=len(visible), browser_identity_fields=False)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--database", type=Path, required=True)
    p.add_argument("--manifest", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    migrate(a.database)
    print(json.dumps(create(a.database, a.manifest, a.output), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

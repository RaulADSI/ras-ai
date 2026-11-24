const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const crypto = require('node:crypto');

const source = fs.readFileSync(path.join(__dirname, '../apps_script/receiver/Code.gs'), 'utf8');
const receiverRoot = path.join(__dirname, '../apps_script/receiver');
const remoteSnapshotRoot = path.join(__dirname, '../apps_script/remote_snapshot_20261009');
const transport = fs.readFileSync(path.join(__dirname, '../apps_script/receiver/Transport.html'), 'utf8')
  .replace(/^<script>\s*/, '').replace(/\s*<\/script>\s*$/, '');
const plain = value => JSON.parse(JSON.stringify(value));
const incrementalSecret = 'incremental-test-secret-32-bytes-minimum';
const hmacVector = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/incremental_receipt_hmac_vector.json'), 'utf8'));

function runtime(options = {}, storage = new Map()) {
  const state = {creates: 0, release: 0, getFolder: 0, served: null};
  const properties = {SUBMISSIONS_FOLDER_ID: 'folder-submissions', REQUIRED_FIELDS_JSON: '["name","payload"]', ...options.properties};
  const namedFiles = name => {
    let read = false;
    const has = storage.has(name);
    return {hasNext: () => has && !read, next: () => {
      if (!has || read) throw new Error('No file');
      read = true;
      return {getName: () => name, getBlob: () => ({getDataAsString: encoding => {
        assert.equal(encoding, 'UTF-8');
        if (options.readError) throw new Error('cannot verify');
        return options.corruptRead ? 'corrupt' : storage.get(name);
      }})};
    }};
  };
  const folder = {
    isTrashed: () => !!options.trashed,
    getFilesByName: namedFiles,
    createFile: blob => {
      state.creates++;
      if (options.createError) throw new Error('sensitive provider error');
      assert.equal(storage.has(blob.name), false, 'must never overwrite an existing name');
      storage.set(blob.name, blob.content);
      if (options.afterWriteError) throw new Error('response lost after saving');
      return {getName: () => blob.name,
        getBlob: () => ({getDataAsString: encoding => {
          assert.equal(encoding, 'UTF-8');
          if (options.readError) throw new Error('cannot verify');
          return options.corruptRead ? 'corrupt' : storage.get(blob.name);
        }})};
    }
  };
  const htmlOutput = {
    setTitle(value) { state.title = value; return this; },
    setSandboxMode(value) { state.mode = value; return this; }
  };
  const context = vm.createContext({
    HtmlService: {SandboxMode: {IFRAME: 'IFRAME'}, createHtmlOutputFromFile(name) { state.served = name; return htmlOutput; }},
    PropertiesService: {getScriptProperties: () => ({getProperty: key => properties[key] ?? null})},
    Utilities: {
      Charset: {UTF_8: 'UTF_8'},
      getUuid: options.uuid || crypto.randomUUID,
      DigestAlgorithm: {SHA_256: 'SHA_256'},
      computeDigest: (algorithm, value) => {
        assert.equal(algorithm, 'SHA_256');
        return [...crypto.createHash('sha256').update(value, 'utf8').digest()]
          .map(byte => byte > 127 ? byte - 256 : byte);
      },
      computeHmacSha256Signature: (value, key) => [...crypto.createHmac('sha256', key).update(value, 'utf8').digest()]
        .map(byte => byte > 127 ? byte - 256 : byte),
      formatDate: (date, zone, format) => { assert.equal(zone, 'UTC'); assert.equal(format, 'yyyyMMdd_HHmmss'); return '20260923_094512'; },
      newBlob: (content, mime, name) => ({content, mime, name, getBytes: () => {
        if (options.blobError) throw new Error('blob failed');
        return [...Buffer.from(content, 'utf8')];
      }})
    },
    DriveApp: {getFolderById: id => {
      state.getFolder++;
      assert.equal(id, 'folder-submissions');
      if (options.folderError) throw new Error('private folder details');
      return folder;
    }},
    LockService: {getScriptLock: () => ({tryLock: milliseconds => {
      assert.equal(milliseconds, 10000); return !options.busy;
    }, releaseLock: () => { state.release++; if (options.releaseError) throw new Error('release failed'); }})},
    console: {log: () => assert.fail('must not log payloads'), error: () => assert.fail('must not log payloads')},
    Logger: {log: () => assert.fail('must not log payloads')}
    ,ContentService: {MimeType: {JSON: 'JSON'}, createTextOutput: value => ({text: value, setMimeType() { return this; }})}
  });
  vm.runInContext(source, context, {filename: 'Code.gs'});
  return {context, state, storage, submit: value => plain(context.procesarFormulario(value))};
}

const payload = () => ({name: 'Prueba de recepción', payload: {notes: 'Bogotá, café ☕ <>& "quote"\n第二行', amount_text: '001.00', values: [0, false, null, '']}});

test('doGet preserves the historical route unless flow is exactly incremental', () => {
  const historical = runtime(); historical.context.doGet();
  assert.equal(historical.state.served, 'IndexLegacy');
  assert.equal(historical.state.mode, 'IFRAME');
  assert.equal(historical.state.title, 'Mi Formulario Personalizado');
  assert.equal(historical.state.getFolder, 0);

  const unknown = runtime(); unknown.context.doGet({parameter: {flow: 'anything-else'}});
  assert.equal(unknown.state.served, 'IndexLegacy');

  const incremental = runtime(); incremental.context.doGet({parameter: {flow: 'incremental'}});
  assert.equal(incremental.state.served, 'IndexIncremental');
  assert.equal(incremental.state.mode, 'IFRAME');
  assert.equal(incremental.state.title, 'Revisión incremental');
  assert.equal(incremental.state.getFolder, 0);

  const exceptions = runtime(); exceptions.context.doGet({parameter: {flow: 'exceptions'}});
  assert.equal(exceptions.state.served, 'IndexExceptions');
  assert.equal(exceptions.state.mode, 'IFRAME');
  assert.equal(exceptions.state.title, 'Excepciones AMEX');
  assert.equal(exceptions.state.getFolder, 0);
});

test('valid Unicode receipt creates exactly one JSON and preserves every payload field', () => {
  const app = runtime(); const sent = payload(); const before = plain(sent);
  const result = app.submit(sent);
  assert.equal(result.success, true);
  assert.match(result.submission_id, /^[a-f0-9-]{36}$/);
  assert.equal(result.file_name, `submission_20260923_094512_${result.submission_id}.json`);
  assert.equal(app.state.creates, 1); assert.equal(app.storage.size, 1);
  const saved = JSON.parse(app.storage.get(result.file_name));
  assert.deepEqual(saved.payload, before); assert.deepEqual(sent, before);
  assert.equal(saved.submission_id, result.submission_id);
  assert.equal(saved.received_at, result.received_at);
  assert.match(saved.received_at, /^\d{4}-\d{2}-\d{2}T.*Z$/);
  assert.equal(app.state.release, 1);
});

for (const [name, value] of Object.entries({undefined: undefined, null: null, empty: {}, array: [], string: 'hello', number: 5, boolean: true})) {
  test(`invalid root: ${name}`, () => {
    const app = runtime(); assert.equal(app.submit(value).error_code, 'VALIDATION_ERROR');
    assert.equal(app.state.creates, 0);
  });
}

test('missing required fields, null and blank fail; zero and false are valid', () => {
  for (const value of [{name: 'Test'}, {name: null, payload: {}}, {name: '  ', payload: {}}]) {
    const app = runtime(); assert.equal(app.submit(value).error_code, 'VALIDATION_ERROR');
    assert.equal(app.state.getFolder, 0);
  }
  assert.equal(runtime().submit({name: false, payload: 0}).success, true);
});

test('reject lossy serialization, accessors, cycles and non-JSON values', () => {
  const bad = [undefined, NaN, Infinity, -0, () => {}, Symbol('x'), 1n, new Date(), new Array(2)];
  for (const value of bad) assert.equal(runtime().submit({name: 'Test', payload: value}).error_code, 'VALIDATION_ERROR');
  const cycle = {}; cycle.self = cycle;
  assert.equal(runtime().submit({name: 'Test', payload: cycle}).error_code, 'VALIDATION_ERROR');
  const accessor = {}; Object.defineProperty(accessor, 'value', {enumerable: true, get() { assert.fail('getter executed'); }});
  assert.equal(runtime().submit({name: 'Test', payload: accessor}).error_code, 'VALIDATION_ERROR');
});

test('payload byte limit counts UTF-8, not characters', () => {
  const sent = {name: 'éééééééééé', payload: '日本語'};
  const json = JSON.stringify(sent, null, 2);
  assert.ok(Buffer.byteLength(json) > json.length);
  assert.equal(runtime({properties: {MAX_PAYLOAD_BYTES: String(json.length)}}).submit(sent).error_code, 'VALIDATION_ERROR');
  assert.equal(runtime({properties: {MAX_PAYLOAD_BYTES: String(Buffer.byteLength(json))}}).submit(sent).success, true);
});

test('depth and node limits reject unbounded nesting', () => {
  let value = {}; for (let i = 0; i < 45; i++) value = {nested: value};
  assert.equal(runtime().submit({name: 'Test', payload: value}).error_code, 'VALIDATION_ERROR');
  assert.equal(runtime().submit({name: 'Test', payload: Array(10001).fill(1)}).error_code, 'VALIDATION_ERROR');
});

test('missing or invalid configuration fails closed, never writes to Drive root', () => {
  for (const properties of [{SUBMISSIONS_FOLDER_ID: null}, {REQUIRED_FIELDS_JSON: null}, {REQUIRED_FIELDS_JSON: '[]'},
    {REQUIRED_FIELDS_JSON: '["name","name"]'}, {MAX_PAYLOAD_BYTES: 'NaN'}, {MAX_PAYLOAD_BYTES: '1048577'}]) {
    const app = runtime({properties});
    assert.equal(app.submit(payload()).error_code, 'INTERNAL_ERROR');
    assert.equal(app.state.getFolder, 0); assert.equal(app.storage.size, 0);
  }
  assert.equal(runtime({blobError: true}).submit(payload()).error_code, 'INTERNAL_ERROR');
});

test('Drive failures and lock contention never report success or retry writes', () => {
  for (const options of [{folderError: true}, {createError: true}, {busy: true}, {trashed: true}]) {
    const app = runtime(options); const result = app.submit(payload());
    assert.equal(result.success, false); assert.equal(result.error_code, 'PERSISTENCE_ERROR');
    assert.ok(app.state.creates <= 1); assert.equal(app.storage.size, 0);
    assert.ok(!JSON.stringify(result).includes('sensitive'));
  }
});

test('uncertain failure after write keeps evidence and returns its receipt without a second create', () => {
  for (const options of [{afterWriteError: true}, {readError: true}, {corruptRead: true}]) {
    const app = runtime(options); const result = app.submit(payload());
    assert.equal(result.success, false); assert.equal(result.persistence_unknown, true);
    assert.equal(app.state.creates, 1); assert.equal(app.storage.size, 1);
    assert.ok(app.storage.has(result.file_name)); assert.ok(result.submission_id);
  }
  assert.equal(runtime({releaseError: true}).submit(payload()).success, true);
});

test('same payload twice creates two distinct receipts, without overwrites', () => {
  const app = runtime(); const sent = payload();
  const first = app.submit(sent), second = app.submit(sent);
  assert.notEqual(first.submission_id, second.submission_id); assert.notEqual(first.file_name, second.file_name);
  assert.equal(app.storage.size, 2);
  assert.deepEqual(JSON.parse(app.storage.get(first.file_name)).payload, JSON.parse(app.storage.get(second.file_name)).payload);
});

test('simulated concurrent executions with identical timestamp have independent IDs', async () => {
  const storage = new Map();
  const results = await Promise.all(Array.from({length: 20}, () => Promise.resolve().then(() => runtime({}, storage).submit(payload()))));
  assert.equal(new Set(results.map(r => r.submission_id)).size, 20);
  assert.equal(new Set(results.map(r => r.file_name)).size, 20);
  assert.equal(storage.size, 20);
});

test('new runtime preserves old evidence and continues receiving', () => {
  const storage = new Map(); const first = runtime({}, storage).submit(payload());
  const bytes = storage.get(first.file_name);
  const second = runtime({}, storage).submit(payload());
  assert.equal(storage.size, 2); assert.equal(storage.get(first.file_name), bytes);
  assert.equal(second.success, true);
});

test('UUID collisions are checked, and exhausted collisions never create a duplicate file', () => {
  const storage = new Map();
  const first = runtime({uuid: () => 'fixed-id'}, storage).submit(payload());
  const app = runtime({uuid: () => 'fixed-id'}, storage);
  assert.equal(app.submit(payload()).error_code, 'PERSISTENCE_ERROR');
  assert.equal(app.state.creates, 0); assert.equal(storage.size, 1);
  let calls = 0;
  const next = runtime({uuid: () => calls++ ? 'second-id' : 'fixed-id'}, storage).submit(payload());
  assert.equal(next.success, true); assert.notEqual(next.file_name, first.file_name);
});

function client(run) {
  const context = vm.createContext(run ? {google: {script: {run}}} : {});
  vm.runInContext(transport, context, {filename: 'Transport.html'});
  return context;
}

test('client bridge sends the unmodified object exactly once and returns the receipt', async () => {
  const app = runtime(); let success, count = 0;
  const runner = {withSuccessHandler(fn) { success = fn; return this; }, withFailureHandler() { return this; },
    procesarFormulario(value) { count++; success(app.submit(value)); }};
  const result = await client(runner).enviarFormularioAppsScript(payload());
  assert.equal(result.success, true); assert.equal(count, 1); assert.equal(app.storage.size, 1);
});

test('client does not retry transport failure or turn structured errors into success', async () => {
  let success, failure, count = 0;
  const runner = {withSuccessHandler(fn) { success = fn; return this; }, withFailureHandler(fn) { failure = fn; return this; },
    procesarFormulario() { count++; failure(new Error('private server details')); }};
  const result = await client(runner).enviarFormularioAppsScript(payload());
  assert.equal(result.error_code, 'TRANSPORT_ERROR'); assert.equal(result.persistence_unknown, true); assert.equal(count, 1);
  runner.procesarFormulario = () => success({success: false, error_code: 'VALIDATION_ERROR', message: 'Missing field'});
  assert.equal((await client(runner).enviarFormularioAppsScript(payload())).error_code, 'VALIDATION_ERROR');
  runner.procesarFormulario = () => success({success: true});
  assert.equal((await client(runner).enviarFormularioAppsScript(payload())).error_code, 'TRANSPORT_ERROR');
  assert.equal((await client().enviarFormularioAppsScript(payload())).persistence_unknown, false);
});

test('manifest preserves the remote runtime baseline while exposing the HMAC-protected exception receiver', () => {
  const manifest = JSON.parse(fs.readFileSync(path.join(receiverRoot, 'appsscript.json'), 'utf8'));
  const remoteManifest = JSON.parse(fs.readFileSync(path.join(remoteSnapshotRoot, 'appsscript.json'), 'utf8'));
  assert.deepEqual({...manifest, webapp: {...manifest.webapp, access: remoteManifest.webapp.access}}, remoteManifest);
  assert.equal(manifest.webapp.executeAs, 'USER_DEPLOYING');
  assert.equal(manifest.webapp.access, 'ANYONE_ANONYMOUS');
  assert.doesNotMatch(source, /GmailApp|SpreadsheetApp|UrlFetchApp|Jdbc|ScriptApp\.getOAuthToken|Logger\.log|console\.log/);
});

test('historical UI is byte-for-byte preserved and incremental UI has an isolated browser contract', () => {
  const remote = fs.readFileSync(path.join(remoteSnapshotRoot, 'Index.html'));
  const legacy = fs.readFileSync(path.join(receiverRoot, 'IndexLegacy.html'));
  assert.deepEqual(legacy, remote);

  const incremental = fs.readFileSync(path.join(receiverRoot, 'IndexIncremental.html'), 'utf8');
  const script = incremental.match(/<script>([\s\S]*)<\/script>/i)?.[1];
  assert.ok(script, 'incremental form must contain a bridge script');
  assert.match(script, /procesarFormularioIncremental\(choices\)/);
  assert.doesNotMatch(script, /provenance_hash|source_row|amount_cents|transaction_id|manifest_sha256|request_id/);
  assert.doesNotMatch(script, /procesarFormulario\(payload\)/);
});

test('incremental bridge reconstructs the real 29-item authority without browser identities', () => {
  const contract = JSON.parse(fs.readFileSync(path.join(__dirname, '../audit/amex_e2e_20260923/incremental_request_v1/request_manifest.json'), 'utf8'));
  const incremental = JSON.parse(fs.readFileSync(path.join(__dirname, '../audit/amex_e2e_20260923/incremental_review_manifest.v1.json'), 'utf8'));
  const authority = contract.items.map(item => ({provenance_hash: item.historical_provenance, source_row: item.source_row, amount_cents: item.amount_cents}));
  assert.equal(authority.length, 29);
  const properties = {INCREMENTAL_REQUEST_ID: contract.request_id, INCREMENTAL_MANIFEST_SHA256: incremental.manifest_sha256,
    INCREMENTAL_AUTHORIZED_ITEMS_JSON: JSON.stringify(authority), INCREMENTAL_RECEIPT_HMAC_SECRET: incrementalSecret};
  const choices = authority.map((_, index) => ({property: index === 0 ? '301 Sharar Ave - 301 Sharar Ave Opa Locka, FL 33054' : '', notes: index === 0 ? 'local bridge test' : ''}));
  const app = runtime({properties});
  const result = plain(app.context.procesarFormularioIncremental(choices));
  assert.equal(result.success, true); assert.equal(result.request_id, contract.request_id);
  assert.equal(result.manifest_sha256, incremental.manifest_sha256); assert.equal(app.storage.size, 1);
  const receipt = JSON.parse(app.storage.get(result.file_name));
  assert.equal(receipt.schema_version, 1); assert.equal(receipt.payload.responses.length, 29);
  assert.equal(receipt.payload.report_type, 'incremental_property_assignment_response');
  assert.deepEqual(Object.keys(receipt.payload.authorization).sort(), ['envelope_version', 'hmac_sha256', 'manifest_sha256', 'request_id']);
  assert.equal(receipt.payload.authorization.envelope_version, 1);
  assert.equal(receipt.payload.authorization.request_id, contract.request_id);
  assert.equal(receipt.payload.authorization.manifest_sha256, incremental.manifest_sha256);
  assert.match(receipt.payload.authorization.hmac_sha256, /^[a-f0-9]{64}$/);
  const signed = app.context.incrementalCanonicalEnvelope_(
    {submission_id: receipt.submission_id, received_at: receipt.received_at},
    {request_id: contract.request_id, manifest_sha256: incremental.manifest_sha256}, receipt.payload.responses);
  assert.equal(receipt.payload.authorization.hmac_sha256,
    crypto.createHmac('sha256', incrementalSecret).update(signed, 'utf8').digest('hex'));
  assert.deepEqual(receipt.payload.responses.map(x => x.provenance_hash), authority.map(x => x.provenance_hash));
  assert.deepEqual(receipt.payload.responses.map(x => x.source_row), authority.map(x => x.source_row));
  assert.deepEqual(receipt.payload.responses.map(x => x.amount_cents), authority.map(x => x.amount_cents));
});

test('incremental bridge rejects malformed selections and invalid authority atomically', () => {
  const authority = Array.from({length: 29}, (_, i) => ({provenance_hash: (i + 1).toString(16).padStart(64, '0'), source_row: i + 1, amount_cents: i + 100}));
  const properties = {INCREMENTAL_REQUEST_ID: '743c35cb06024d088e6d12a6c84de580',
    INCREMENTAL_MANIFEST_SHA256: '4be91eb70dbe159d360b3dbf36df99296090f3074b381f8b1d415a4c3aa86407',
    INCREMENTAL_AUTHORIZED_ITEMS_JSON: JSON.stringify(authority), INCREMENTAL_RECEIPT_HMAC_SECRET: incrementalSecret};
  const valid = authority.map(() => ({property: '', notes: ''}));
  for (const selections of [valid.slice(0, 28), valid.concat({property: '', notes: ''}),
    valid.map((x, i) => i === 0 ? {property: '', notes: '', provenance_hash: 'browser'} : x), [{}]]) {
    const app = runtime({properties}); const result = plain(app.context.procesarFormularioIncremental(selections));
    assert.equal(result.success, false); assert.equal(app.storage.size, 0); assert.equal(app.state.creates, 0);
  }
  for (const bad of [
    {...properties, INCREMENTAL_REQUEST_ID: 'wrong'},
    {...properties, INCREMENTAL_MANIFEST_SHA256: 'wrong'},
    {...properties, INCREMENTAL_AUTHORIZED_ITEMS_JSON: JSON.stringify(authority.slice(0, 28))},
    {...properties, INCREMENTAL_AUTHORIZED_ITEMS_JSON: JSON.stringify(authority.slice(0, 28).concat(authority[0]))}
  ]) {
    const app = runtime({properties: bad}); const result = plain(app.context.procesarFormularioIncremental(valid));
    assert.equal(result.success, false); assert.equal(app.storage.size, 0); assert.equal(app.state.creates, 0);
  }
});

test('missing incremental properties reject before any persistence and never impair the historical receiver', () => {
  const incremental = runtime();
  const result = plain(incremental.context.procesarFormularioIncremental(Array.from({length: 29}, () => ({property: '', notes: ''}))));
  assert.equal(result.success, false);
  assert.equal(result.error_code, 'INTERNAL_ERROR');
  assert.equal(incremental.state.creates, 0);
  assert.equal(incremental.storage.size, 0);

  const historical = runtime();
  assert.equal(historical.submit(payload()).success, true);
  assert.equal(historical.state.creates, 1);
});

test('the generic endpoint rejects the reserved incremental receipt contract before persistence', () => {
  const app = runtime({properties: {REQUIRED_FIELDS_JSON: '["report_type","responses"]'}});
  const result = app.submit({report_type: 'incremental_property_assignment_response', authorization: {
    request_id: '743c35cb06024d088e6d12a6c84de580', manifest_sha256: '4be91eb70dbe159d360b3dbf36df99296090f3074b381f8b1d415a4c3aa86407',
    hmac_sha256: '0'.repeat(64)
  }, responses: []});
  assert.equal(result.success, false);
  assert.equal(result.error_code, 'VALIDATION_ERROR');
  assert.equal(app.state.creates, 0);
  assert.equal(app.storage.size, 0);
});

test('only the intended Apps Script functions are public receipt endpoints', () => {
  const publicFunctions = [...source.matchAll(/^function\s+([A-Za-z_$][\w$]*)\s*\(/gm)]
    .map(match => match[1]).filter(name => !name.endsWith('_')).sort();
  assert.deepEqual(publicFunctions, ['cargarExcepcionesG4', 'doGet', 'doPost', 'procesarFormulario',
    'procesarFormularioExcepcionesG4', 'procesarFormularioIncremental']);
});

function exceptionPublication(app) {
  const workflow = {schema_version: 1, workflow_id: 'a'.repeat(64), run_id: 'b'.repeat(64),
    sender_source: 'rentify-g4-automated-intake', cases: [{exception_id: 'c'.repeat(64), transaction_id: 17,
      exception_type: 'MISSING_COMPANY_ASSIGNMENT', evidence_hash: 'd'.repeat(64)}]};
  const publication = {schema_version: 1, event_type: 'g4_exception_workflow_published', workflow,
    workflow_manifest_sha256: app.context.exceptionSha256_(app.context.exceptionWorkflowCanonicalEnvelope_(workflow)),
    published_at_utc: new Date().toISOString(), nonce: 'e'.repeat(32), idempotency_key: 'f'.repeat(64)};
  publication.hmac_sha256 = crypto.createHmac('sha256', 'publish-test-secret-32-bytes-minimum')
    .update(app.context.exceptionPublishCanonicalEnvelope_(publication), 'utf8').digest('hex');
  return publication;
}

test('signed exception publication and receipt are idempotent end to end', () => {
  const app = runtime({properties: {G4_EXCEPTION_PUBLISH_HMAC_SECRET: 'publish-test-secret-32-bytes-minimum',
    G4_EXCEPTION_RECEIPT_HMAC_SECRET: 'receipt-test-secret-32-bytes-minimum'}});
  const publication = exceptionPublication(app);
  const publish = value => JSON.parse(app.context.doPost({postData: {contents: JSON.stringify(value)}}).text);
  const firstPublish = publish(publication), secondPublish = publish(publication);
  assert.equal(firstPublish.success, true); assert.equal(firstPublish.duplicate, false);
  assert.equal(secondPublish.success, true); assert.equal(secondPublish.duplicate, true);
  const loaded = plain(app.context.cargarExcepcionesG4(publication.workflow.workflow_id));
  assert.equal(loaded.success, true); assert.deepEqual(loaded.cases, [{exception_id: 'c'.repeat(64), transaction_id: 17,
    exception_type: 'MISSING_COMPANY_ASSIGNMENT', evidence_hash: 'd'.repeat(64)}]);
  const first = plain(app.context.procesarFormularioExcepcionesG4(publication.workflow.workflow_id, [{notes: 'Invoice requested'}]));
  const repeated = plain(app.context.procesarFormularioExcepcionesG4(publication.workflow.workflow_id, [{notes: 'Invoice requested'}]));
  assert.equal(first.success, true); assert.equal(first.duplicate, false);
  assert.equal(repeated.success, true); assert.equal(repeated.duplicate, true);
  assert.equal(repeated.submission_id, first.submission_id); assert.equal(app.storage.size, 2);
  const receipt = JSON.parse(app.storage.get(first.file_name));
  assert.equal(receipt.payload.authorization.idempotency_key, first.idempotency_key);
  const envelope = app.context.exceptionReceiptCanonicalEnvelope_({submission_id: receipt.submission_id,
    received_at: receipt.received_at}, {workflow_id: publication.workflow.workflow_id, run_id: publication.workflow.run_id,
    sender_source: publication.workflow.sender_source, workflow_manifest_sha256: publication.workflow_manifest_sha256},
    receipt.payload.responses, first.idempotency_key);
  assert.equal(crypto.createHmac('sha256', 'receipt-test-secret-32-bytes-minimum').update(envelope, 'utf8').digest('hex'),
    receipt.payload.authorization.hmac_sha256);
});

test('unsigned exception publication is rejected before Drive persistence', () => {
  const app = runtime({properties: {G4_EXCEPTION_PUBLISH_HMAC_SECRET: 'publish-test-secret-32-bytes-minimum',
    G4_EXCEPTION_RECEIPT_HMAC_SECRET: 'receipt-test-secret-32-bytes-minimum'}});
  const publication = exceptionPublication(app); publication.hmac_sha256 = '0'.repeat(64);
  const result = JSON.parse(app.context.doPost({postData: {contents: JSON.stringify(publication)}}).text);
  assert.equal(result.success, false); assert.equal(app.storage.size, 0);
});

test('shared Unicode HMAC vector fixes the exact canonical UTF-8 bytes', () => {
  const app = runtime();
  const receipt = hmacVector.receipt;
  const authorization = receipt.payload.authorization;
  const envelope = app.context.incrementalCanonicalEnvelope_(
    {submission_id: receipt.submission_id, received_at: receipt.received_at},
    {request_id: authorization.request_id, manifest_sha256: authorization.manifest_sha256}, receipt.payload.responses);
  assert.equal(Buffer.from(envelope, 'utf8').toString('base64'), hmacVector.canonical_utf8_base64);
  assert.equal(crypto.createHmac('sha256', hmacVector.secret).update(envelope, 'utf8').digest('hex'),
    authorization.hmac_sha256);
});

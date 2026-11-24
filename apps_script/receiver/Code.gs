/** HTTPS intake only. No accounting, catalog, identity or ledger decisions. */
function doGet(e) {
  // Routing selects presentation only. It never supplies incremental authority.
  var flow = e && e.parameter ? e.parameter.flow : null;
  if (flow === 'incremental') {
    return HtmlService.createHtmlOutputFromFile('IndexIncremental')
      .setTitle('Revisión incremental')
      .setSandboxMode(HtmlService.SandboxMode.IFRAME);
  }
  if (flow === 'exceptions') {
    return HtmlService.createHtmlOutputFromFile('IndexExceptions')
      .setTitle('Excepciones AMEX')
      .setSandboxMode(HtmlService.SandboxMode.IFRAME);
  }
  return HtmlService.createHtmlOutputFromFile('IndexLegacy')
    .setTitle('Mi Formulario Personalizado')
    .setSandboxMode(HtmlService.SandboxMode.IFRAME);
}

/** One invocation is one receipt. Identical payloads intentionally get new IDs. */
function procesarFormulario(formulario) {
  // The reserved contract can only be constructed by the incremental bridge.
  if (formulario && !Array.isArray(formulario) &&
      (formulario.report_type === 'incremental_property_assignment_response' ||
       formulario.report_type === 'g4_exception_response')) {
    return failure_('VALIDATION_ERROR', 'El tipo de revisión incremental está reservado.');
  }
  return procesarFormularioConSettings_(formulario, null);
}

/** Signed server-to-server workflow publication.  It never touches Rentify's ledger. */
function doPost(e) {
  var publication;
  try {
    if (!e || !e.postData || typeof e.postData.contents !== 'string') throw new Error('Missing body');
    publication = JSON.parse(e.postData.contents);
    return exceptionJsonOutput_(publishExceptionWorkflow_(publication));
  } catch (error) {
    var code = error && error.kind === 'AUTHENTICATION' ? 'AUTHENTICATION_ERROR' :
      (error && error.kind === 'PERSISTENCE' ? 'PERSISTENCE_ERROR' : 'VALIDATION_ERROR');
    return exceptionJsonOutput_(failure_(code, code === 'AUTHENTICATION_ERROR' ?
      'La autenticación de la publicación falló.' : 'La publicación de excepciones no es válida.'));
  }
}

/** Browser obtains display-only case references from a server-persisted manifest. */
function cargarExcepcionesG4(workflowId) {
  try {
    var authority = exceptionAuthority_(workflowId);
    return {success: true, workflow_id: authority.workflow_id, run_id: authority.run_id,
            cases: authority.cases.map(function (item) {
              return {exception_id: item.exception_id, transaction_id: item.transaction_id,
                      exception_type: item.exception_type, evidence_hash: item.evidence_hash};
            })};
  } catch (error) {
    return failure_('VALIDATION_ERROR', 'La revisión de excepciones no está disponible.');
  }
}

/** Browser can provide only ordered notes.  All accounting identities come from the signed manifest. */
function procesarFormularioExcepcionesG4(workflowId, selecciones) {
  var authority;
  try { authority = exceptionAuthority_(workflowId); } catch (error) {
    return failure_('VALIDATION_ERROR', 'La revisión de excepciones no está disponible.');
  }
  if (!Array.isArray(selecciones) || selecciones.length !== authority.cases.length) {
    return failure_('VALIDATION_ERROR', 'La revisión debe contener exactamente los casos autorizados.');
  }
  var responses = [];
  for (var i = 0; i < selecciones.length; i += 1) {
    var choice = selecciones[i];
    if (!choice || Array.isArray(choice) || typeof choice !== 'object' ||
        Object.keys(choice).join(',') !== 'notes' || typeof choice.notes !== 'string' || choice.notes.length > 4000) {
      return failure_('VALIDATION_ERROR', 'Las notas de excepción no son válidas.');
    }
    var item = authority.cases[i];
    responses.push({exception_id: item.exception_id, transaction_id: item.transaction_id,
                    exception_type: item.exception_type, evidence_hash: item.evidence_hash, notes: choice.notes});
  }
  return persistExceptionReceipt_(authority, responses);
}

/** Incremental route: browser supplies ordered choices only, never identities. */
function procesarFormularioIncremental(selecciones) {
  var authority;
  try { authority = incrementalAuthority_(); } catch (error) {
    return failure_('INTERNAL_ERROR', 'La revisión incremental no está configurada.');
  }
  if (!Array.isArray(selecciones) || selecciones.length !== authority.items.length) {
    return failure_('VALIDATION_ERROR', 'La revisión debe contener exactamente las filas autorizadas.');
  }
  var responses = [];
  for (var i = 0; i < selecciones.length; i += 1) {
    var choice = selecciones[i];
    if (!choice || Array.isArray(choice) || typeof choice !== 'object' ||
        Object.keys(choice).sort().join(',') !== 'notes,property' ||
        typeof choice.property !== 'string' || typeof choice.notes !== 'string') {
      return failure_('VALIDATION_ERROR', 'Las selecciones incrementales no son válidas.');
    }
    var item = authority.items[i];
    responses.push({provenance_hash: item.provenance_hash, source_row: item.source_row,
                    amount_cents: item.amount_cents, property: choice.property, notes: choice.notes});
  }
  var result = procesarFormularioConSettings_(null, ['report_type', 'authorization', 'responses'],
    function (receipt) {
      return {
        report_type: 'incremental_property_assignment_response',
        authorization: incrementalAuthorization_(authority, responses, receipt),
        responses: responses
      };
    });
  // Evidence only; receipt v1 remains the strict four-field envelope.
  if (result.success) {
    result.request_id = authority.request_id;
    result.manifest_sha256 = authority.manifest_sha256;
  }
  return result;
}

function procesarFormularioConSettings_(formulario, requiredFieldsOverride, payloadFactory) {
  var settings;
  try {
    settings = settings_();
    if (requiredFieldsOverride) settings.requiredFields = requiredFieldsOverride;
  } catch (error) {
    return failure_('INTERNAL_ERROR', 'La recepción no está configurada. Contacta al administrador.');
  }
  var serialized;
  if (!payloadFactory) {
    try { serialized = validatedSerializedPayload_(formulario, settings); } catch (error) {
      return failure_(error && error.kind === 'INTERNAL' ? 'INTERNAL_ERROR' : 'VALIDATION_ERROR',
                      error && error.kind === 'INTERNAL' ? 'No se pudo preparar la recepción.' :
                        'El formulario debe ser un objeto JSON no vacío, válido y de tamaño permitido.');
    }
  }

  var lock;
  var locked = false;
  var receipt = null;
  var writeAttempted = false;
  try {
    lock = LockService.getScriptLock();
    locked = lock.tryLock(10000);
    if (!locked) {
      return failure_('PERSISTENCE_ERROR', 'La recepción está ocupada. Inténtalo de nuevo.', null, false);
    }
    var folder = DriveApp.getFolderById(settings.folderId);
    if (folder.isTrashed()) {
      return failure_('PERSISTENCE_ERROR', 'La carpeta de recepción no está disponible.', null, false);
    }
    // The lock and collision check protect names even if a UUID collision occurs.
    for (var attempt = 0; attempt < 3; attempt += 1) {
      var now = new Date();
      var id = Utilities.getUuid();
      var filename = 'submission_' + Utilities.formatDate(now, 'UTC', 'yyyyMMdd_HHmmss') + '_' + id + '.json';
      if (!folder.getFilesByName(filename).hasNext()) {
        receipt = {submission_id: id, file_name: filename, received_at: now.toISOString()};
        break;
      }
    }
    if (!receipt) {
      return failure_('PERSISTENCE_ERROR', 'No se pudo reservar un identificador de recepción.', null, false);
    }
    if (payloadFactory) {
      try {
        formulario = payloadFactory(receipt);
        serialized = validatedSerializedPayload_(formulario, settings);
      } catch (error) {
        return failure_(error && error.kind === 'INTERNAL' ? 'INTERNAL_ERROR' : 'VALIDATION_ERROR',
                        error && error.kind === 'INTERNAL' ? 'No se pudo preparar la recepción.' :
                          'La revisión incremental no es válida.', null, false);
      }
    }
    var document = {
      schema_version: 1,
      submission_id: receipt.submission_id,
      received_at: receipt.received_at,
      payload: JSON.parse(serialized)
    };
    var content = JSON.stringify(document, null, 2);
    var blob = Utilities.newBlob(content, 'application/json', receipt.file_name);
    writeAttempted = true;
    // Deliberately one create call; no overwrite, deletion, or automatic retry.
    var file = folder.createFile(blob);
    if (!file || file.getName() !== receipt.file_name ||
        file.getBlob().getDataAsString('UTF-8') !== content) {
      throw new Error('Persistence verification failed');
    }
    return {success: true, submission_id: receipt.submission_id,
      file_name: receipt.file_name, received_at: receipt.received_at};
  } catch (error) {
    // No exception text, submitted data, tokens, or OAuth credentials in logs.
    return failure_('PERSISTENCE_ERROR',
      writeAttempted ? 'No se pudo confirmar la persistencia. Comprueba la recepción antes de reenviar.' :
        'No se pudo acceder a la carpeta de recepción.', receipt, writeAttempted);
  } finally {
    if (locked) {
      try { lock.releaseLock(); } catch (ignored) { /* Do not mask a persisted receipt. */ }
    }
  }
}

function validatedSerializedPayload_(formulario, settings) {
  var serialized;
  try { serialized = serializePayload_(formulario); } catch (error) {
    throw {kind: 'VALIDATION'};
  }
  try {
    if (Utilities.newBlob(serialized).getBytes().length > settings.maxBytes) throw {kind: 'VALIDATION'};
  } catch (error) {
    if (error && error.kind === 'VALIDATION') throw error;
    throw {kind: 'INTERNAL'};
  }
  if (!requiredFieldsPresent_(formulario, settings.requiredFields)) {
    throw {kind: 'VALIDATION'};
  }
  return serialized;
}

function incrementalAuthority_() {
  var p = PropertiesService.getScriptProperties();
  var requestId = p.getProperty('INCREMENTAL_REQUEST_ID');
  var manifestSha = p.getProperty('INCREMENTAL_MANIFEST_SHA256');
  var items = JSON.parse(p.getProperty('INCREMENTAL_AUTHORIZED_ITEMS_JSON') || 'null');
  var receiptSecret = p.getProperty('INCREMENTAL_RECEIPT_HMAC_SECRET');
  if (typeof requestId !== 'string' || !/^[a-f0-9]{32}$/.test(requestId) ||
      typeof manifestSha !== 'string' || !/^[a-f0-9]{64}$/.test(manifestSha) ||
      !Array.isArray(items) || items.length !== 29 || typeof receiptSecret !== 'string' ||
      Utilities.newBlob(receiptSecret).getBytes().length < 32) throw new Error('Invalid authority');
  var seen = {};
  items.forEach(function (item) {
    if (!item || Object.keys(item).sort().join(',') !== 'amount_cents,provenance_hash,source_row' ||
        typeof item.provenance_hash !== 'string' || !/^[a-f0-9]{64}$/.test(item.provenance_hash) ||
        !Number.isInteger(item.source_row) || !Number.isInteger(item.amount_cents) || seen[item.provenance_hash]) {
      throw new Error('Invalid authority item');
    }
    seen[item.provenance_hash] = true;
  });
  return {request_id: requestId, manifest_sha256: manifestSha, items: items, receipt_secret: receiptSecret};
}

function incrementalAuthorization_(authority, responses, receipt) {
  var envelope = incrementalCanonicalEnvelope_(receipt, authority, responses);
  var bytes = Utilities.computeHmacSha256Signature(envelope, authority.receipt_secret, Utilities.Charset.UTF_8);
  var signature = bytes.map(function (byte) {
    return (byte < 0 ? byte + 256 : byte).toString(16).padStart(2, '0');
  }).join('');
  return {envelope_version: 1, request_id: authority.request_id, manifest_sha256: authority.manifest_sha256,
          hmac_sha256: signature};
}

function incrementalCanonicalEnvelope_(receipt, authority, responses) {
  var out = 'incremental-receipt-v1\n';
  out += canonicalIntegerField_('envelope_version', 1);
  out += canonicalIntegerField_('schema_version', 1);
  out += canonicalTextField_('submission_id', receipt.submission_id);
  out += canonicalTextField_('received_at', receipt.received_at);
  out += canonicalTextField_('report_type', 'incremental_property_assignment_response');
  out += canonicalTextField_('request_id', authority.request_id);
  out += canonicalTextField_('manifest_sha256', authority.manifest_sha256);
  out += canonicalIntegerField_('response_count', responses.length);
  responses.forEach(function (response, index) {
    out += canonicalIntegerField_('response_index', index);
    out += canonicalTextField_('provenance_hash', response.provenance_hash);
    out += canonicalIntegerField_('source_row', response.source_row);
    out += canonicalIntegerField_('amount_cents', response.amount_cents);
    out += canonicalTextField_('property', response.property);
    out += canonicalTextField_('notes', response.notes);
  });
  return out;
}

function canonicalTextField_(name, value) {
  if (typeof value !== 'string') throw new Error('Invalid canonical text');
  return name + ':' + Utilities.newBlob(value).getBytes().length + ':' + value + '\n';
}

function canonicalIntegerField_(name, value) {
  if (!Number.isInteger(value)) throw new Error('Invalid canonical integer');
  return name + ':' + String(value) + '\n';
}

/* G4 exception workflow contract.  The browser never supplies a transaction,
 * category, evidence hash, run ID, or signature.  Those values are reconstructed
 * from a manifest published by Rentify and authenticated with a separate secret. */
function exceptionWorkflowCanonicalEnvelope_(workflow) {
  var out = 'g4-exception-workflow-v1\n';
  out += canonicalIntegerField_('schema_version', workflow.schema_version);
  out += canonicalTextField_('workflow_id', workflow.workflow_id);
  out += canonicalTextField_('run_id', workflow.run_id);
  out += canonicalTextField_('sender_source', workflow.sender_source);
  out += canonicalIntegerField_('case_count', workflow.cases.length);
  workflow.cases.forEach(function (item, index) {
    out += canonicalIntegerField_('case_index', index);
    out += canonicalTextField_('exception_id', item.exception_id);
    out += canonicalIntegerField_('transaction_id', item.transaction_id);
    out += canonicalTextField_('exception_type', item.exception_type);
    out += canonicalTextField_('evidence_hash', item.evidence_hash);
  });
  return out;
}

function exceptionPublishCanonicalEnvelope_(publication) {
  var out = 'g4-exception-publish-v1\n';
  out += canonicalIntegerField_('schema_version', publication.schema_version);
  out += canonicalTextField_('event_type', publication.event_type);
  out += canonicalTextField_('published_at_utc', publication.published_at_utc);
  out += canonicalTextField_('nonce', publication.nonce);
  out += canonicalTextField_('idempotency_key', publication.idempotency_key);
  out += canonicalTextField_('workflow_manifest_sha256', publication.workflow_manifest_sha256);
  out += exceptionWorkflowCanonicalEnvelope_(publication.workflow);
  return out;
}

function exceptionReceiptCanonicalEnvelope_(receipt, authority, responses, idempotencyKey) {
  var out = 'g4-exception-receipt-v1\n';
  out += canonicalIntegerField_('envelope_version', 1);
  out += canonicalIntegerField_('schema_version', 1);
  out += canonicalTextField_('submission_id', receipt.submission_id);
  out += canonicalTextField_('received_at', receipt.received_at);
  out += canonicalTextField_('report_type', 'g4_exception_response');
  out += canonicalTextField_('workflow_id', authority.workflow_id);
  out += canonicalTextField_('run_id', authority.run_id);
  out += canonicalTextField_('workflow_manifest_sha256', authority.workflow_manifest_sha256);
  out += canonicalTextField_('sender_source', authority.sender_source);
  out += canonicalTextField_('idempotency_key', idempotencyKey);
  out += canonicalIntegerField_('response_count', responses.length);
  responses.forEach(function (response, index) {
    out += canonicalIntegerField_('response_index', index);
    out += canonicalTextField_('exception_id', response.exception_id);
    out += canonicalIntegerField_('transaction_id', response.transaction_id);
    out += canonicalTextField_('exception_type', response.exception_type);
    out += canonicalTextField_('evidence_hash', response.evidence_hash);
    out += canonicalTextField_('notes', response.notes);
  });
  return out;
}

function exceptionResponseIdempotency_(authority, responses) {
  var out = 'g4-exception-response-idempotency-v1\n';
  out += canonicalTextField_('workflow_id', authority.workflow_id);
  out += canonicalTextField_('run_id', authority.run_id);
  out += canonicalTextField_('workflow_manifest_sha256', authority.workflow_manifest_sha256);
  out += canonicalIntegerField_('response_count', responses.length);
  responses.forEach(function (response, index) {
    out += canonicalIntegerField_('response_index', index);
    out += canonicalTextField_('exception_id', response.exception_id);
    out += canonicalIntegerField_('transaction_id', response.transaction_id);
    out += canonicalTextField_('exception_type', response.exception_type);
    out += canonicalTextField_('evidence_hash', response.evidence_hash);
    out += canonicalTextField_('notes', response.notes);
  });
  return exceptionSha256_(out);
}

function exceptionSha256_(value) {
  return Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, value, Utilities.Charset.UTF_8)
    .map(function (byte) { return (byte < 0 ? byte + 256 : byte).toString(16).padStart(2, '0'); }).join('');
}

function exceptionHmac_(value, secret) {
  return Utilities.computeHmacSha256Signature(value, secret, Utilities.Charset.UTF_8)
    .map(function (byte) { return (byte < 0 ? byte + 256 : byte).toString(16).padStart(2, '0'); }).join('');
}

function exceptionConstantTimeEqual_(left, right) {
  if (typeof left !== 'string' || typeof right !== 'string') return false;
  var length = Math.max(left.length, right.length), difference = left.length ^ right.length;
  for (var i = 0; i < length; i += 1) {
    difference |= (i < left.length ? left.charCodeAt(i) : 0) ^ (i < right.length ? right.charCodeAt(i) : 0);
  }
  return difference === 0;
}

function exceptionFreshTimestamp_(value) {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}T.*Z$/.test(value)) return false;
  var parsed = new Date(value).getTime();
  if (!Number.isFinite(parsed)) return false;
  var configured = PropertiesService.getScriptProperties().getProperty('G4_EXCEPTION_PUBLISH_MAX_AGE_SECONDS');
  var maxAge = configured === null ? 300 : Number(configured);
  if (!Number.isInteger(maxAge) || maxAge < 60 || maxAge > 900) return false;
  return Math.abs(new Date().getTime() - parsed) <= maxAge * 1000;
}

function exceptionAuthority_(workflowId) {
  if (typeof workflowId !== 'string' || !/^[a-f0-9]{64}$/.test(workflowId)) throw new Error('Invalid workflow');
  var settings = settings_();
  var folder = DriveApp.getFolderById(settings.folderId);
  if (folder.isTrashed()) throw new Error('Folder unavailable');
  var filename = 'g4_exception_workflow_' + workflowId + '.json';
  var files = folder.getFilesByName(filename);
  if (!files.hasNext()) throw new Error('Workflow absent');
  var document = JSON.parse(files.next().getBlob().getDataAsString('UTF-8'));
  var workflow = document && document.workflow;
  if (!document || document.schema_version !== 1 || document.event_type !== 'g4_exception_workflow_published' ||
      document.workflow_manifest_sha256 !== exceptionSha256_(exceptionWorkflowCanonicalEnvelope_(workflow)) ||
      !exceptionWorkflowValid_(workflow) || workflow.workflow_id !== workflowId) throw new Error('Invalid workflow evidence');
  return {workflow_id: workflow.workflow_id, run_id: workflow.run_id, sender_source: workflow.sender_source,
          workflow_manifest_sha256: document.workflow_manifest_sha256, cases: workflow.cases,
          receipt_secret: exceptionReceiptSecret_()};
}

function exceptionWorkflowValid_(workflow) {
  if (!workflow || Object.keys(workflow).sort().join(',') !== 'cases,run_id,schema_version,sender_source,workflow_id' ||
      workflow.schema_version !== 1 || typeof workflow.workflow_id !== 'string' || !/^[a-f0-9]{64}$/.test(workflow.workflow_id) ||
      typeof workflow.run_id !== 'string' || !/^[a-f0-9]{64}$/.test(workflow.run_id) ||
      typeof workflow.sender_source !== 'string' || !/^[a-z0-9._-]{3,100}$/.test(workflow.sender_source) ||
      !Array.isArray(workflow.cases) || !workflow.cases.length || workflow.cases.length > 1000) return false;
  var seen = {};
  return workflow.cases.every(function (item) {
    if (!item || Object.keys(item).sort().join(',') !== 'evidence_hash,exception_id,exception_type,transaction_id' ||
        typeof item.exception_id !== 'string' || !/^[a-f0-9]{64}$/.test(item.exception_id) ||
        !Number.isInteger(item.transaction_id) || item.transaction_id < 1 ||
        typeof item.exception_type !== 'string' || !/^[A-Z0-9_]{3,100}$/.test(item.exception_type) ||
        typeof item.evidence_hash !== 'string' || !/^[a-f0-9]{64}$/.test(item.evidence_hash) || seen[item.exception_id]) return false;
    seen[item.exception_id] = true;
    return true;
  });
}

function exceptionReceiptSecret_() {
  var secret = PropertiesService.getScriptProperties().getProperty('G4_EXCEPTION_RECEIPT_HMAC_SECRET');
  if (typeof secret !== 'string' || Utilities.newBlob(secret).getBytes().length < 32) throw new Error('Invalid receipt secret');
  return secret;
}

function exceptionPublishSecret_() {
  var secret = PropertiesService.getScriptProperties().getProperty('G4_EXCEPTION_PUBLISH_HMAC_SECRET');
  if (typeof secret !== 'string' || Utilities.newBlob(secret).getBytes().length < 32) throw new Error('Invalid publish secret');
  return secret;
}

function publishExceptionWorkflow_(publication) {
  if (!publication || Object.keys(publication).sort().join(',') !==
      'event_type,hmac_sha256,idempotency_key,nonce,published_at_utc,schema_version,workflow,workflow_manifest_sha256' ||
      publication.schema_version !== 1 || publication.event_type !== 'g4_exception_workflow_published' ||
      !exceptionFreshTimestamp_(publication.published_at_utc) ||
      typeof publication.nonce !== 'string' || !/^[a-f0-9]{32,64}$/.test(publication.nonce) ||
      typeof publication.idempotency_key !== 'string' || !/^[a-f0-9]{64}$/.test(publication.idempotency_key) ||
      typeof publication.hmac_sha256 !== 'string' || !/^[a-f0-9]{64}$/.test(publication.hmac_sha256) ||
      !exceptionWorkflowValid_(publication.workflow)) throw {kind: 'VALIDATION'};
  var manifest = exceptionSha256_(exceptionWorkflowCanonicalEnvelope_(publication.workflow));
  if (publication.workflow_manifest_sha256 !== manifest ||
      !exceptionConstantTimeEqual_(publication.hmac_sha256,
                                   exceptionHmac_(exceptionPublishCanonicalEnvelope_(publication), exceptionPublishSecret_()))) {
    throw {kind: 'AUTHENTICATION'};
  }
  var settings, folder;
  try {
    settings = settings_(); folder = DriveApp.getFolderById(settings.folderId);
    if (folder.isTrashed()) throw new Error('Folder unavailable');
  } catch (error) { throw {kind: 'PERSISTENCE'}; }
  var filename = 'g4_exception_workflow_' + publication.workflow.workflow_id + '.json';
  var content = JSON.stringify(publication, null, 2), lock = LockService.getScriptLock(), locked = false;
  try {
    locked = lock.tryLock(10000);
    if (!locked) return failure_('PERSISTENCE_ERROR', 'La publicación está ocupada.', null, false);
    var files = folder.getFilesByName(filename);
    if (files.hasNext()) {
      var old = JSON.parse(files.next().getBlob().getDataAsString('UTF-8'));
      if (!old || old.workflow_manifest_sha256 !== manifest || old.idempotency_key !== publication.idempotency_key) {
        return failure_('VALIDATION_ERROR', 'El workflow ya existe con otro contenido.');
      }
      return {success: true, workflow_id: publication.workflow.workflow_id, duplicate: true,
              workflow_manifest_sha256: manifest};
    }
    var file = folder.createFile(Utilities.newBlob(content, 'application/json', filename));
    if (!file || file.getName() !== filename || file.getBlob().getDataAsString('UTF-8') !== content) throw new Error('Unconfirmed write');
    return {success: true, workflow_id: publication.workflow.workflow_id, duplicate: false,
            workflow_manifest_sha256: manifest};
  } finally {
    if (locked) try { lock.releaseLock(); } catch (ignored) {}
  }
}

function persistExceptionReceipt_(authority, responses) {
  var settings, folder, lock, locked = false, idempotencyKey, filename;
  try {
    settings = settings_(); folder = DriveApp.getFolderById(settings.folderId);
    if (folder.isTrashed()) throw new Error('Folder unavailable');
    idempotencyKey = exceptionResponseIdempotency_(authority, responses);
    filename = 'g4_exception_receipt_' + authority.workflow_id + '_' + idempotencyKey + '.json';
    lock = LockService.getScriptLock(); locked = lock.tryLock(10000);
    if (!locked) return failure_('PERSISTENCE_ERROR', 'La recepción está ocupada. Inténtalo de nuevo.', null, false);
    var files = folder.getFilesByName(filename);
    if (files.hasNext()) {
      var existing = JSON.parse(files.next().getBlob().getDataAsString('UTF-8'));
      return {success: true, duplicate: true, submission_id: existing.submission_id, file_name: filename,
              received_at: existing.received_at, workflow_id: authority.workflow_id, idempotency_key: idempotencyKey};
    }
    var receipt = {submission_id: Utilities.getUuid(), received_at: new Date().toISOString()};
    var authorization = {envelope_version: 1, workflow_id: authority.workflow_id, run_id: authority.run_id,
      workflow_manifest_sha256: authority.workflow_manifest_sha256, sender_source: authority.sender_source,
      idempotency_key: idempotencyKey};
    authorization.hmac_sha256 = exceptionHmac_(exceptionReceiptCanonicalEnvelope_(receipt, authority, responses, idempotencyKey), authority.receipt_secret);
    var document = {schema_version: 1, submission_id: receipt.submission_id, received_at: receipt.received_at,
      payload: {report_type: 'g4_exception_response', authorization: authorization, responses: responses}};
    var content = JSON.stringify(document, null, 2);
    var file = folder.createFile(Utilities.newBlob(content, 'application/json', filename));
    if (!file || file.getName() !== filename || file.getBlob().getDataAsString('UTF-8') !== content) throw new Error('Unconfirmed write');
    return {success: true, duplicate: false, submission_id: receipt.submission_id, file_name: filename,
            received_at: receipt.received_at, workflow_id: authority.workflow_id, idempotency_key: idempotencyKey};
  } catch (error) {
    return failure_('PERSISTENCE_ERROR', 'No se pudo confirmar la recepción. Comprueba el receipt antes de reenviar.',
                    null, true);
  } finally {
    if (locked) try { lock.releaseLock(); } catch (ignored) {}
  }
}

function exceptionJsonOutput_(value) {
  return ContentService.createTextOutput(JSON.stringify(value)).setMimeType(ContentService.MimeType.JSON);
}

function failure_(code, message, receipt, uncertain) {
  var result = {success: false, error_code: code, message: message};
  if (typeof uncertain === 'boolean') result.persistence_unknown = uncertain;
  if (receipt) {
    result.submission_id = receipt.submission_id;
    result.file_name = receipt.file_name;
  }
  return result;
}

function settings_() {
  var properties = PropertiesService.getScriptProperties();
  var folderId = properties.getProperty('SUBMISSIONS_FOLDER_ID');
  var fields = JSON.parse(properties.getProperty('REQUIRED_FIELDS_JSON') || 'null');
  var size = properties.getProperty('MAX_PAYLOAD_BYTES');
  var maxBytes = size === null ? 262144 : Number(size);
  if (typeof folderId !== 'string' || !/^[A-Za-z0-9_-]+$/.test(folderId) ||
      !Array.isArray(fields) || !fields.length || fields.length > 100 ||
      !fields.every(function (field) { return typeof field === 'string' && field.trim() === field && field.length > 0 && field.length <= 200; }) ||
      new Set(fields).size !== fields.length ||
      !Number.isInteger(maxBytes) || maxBytes < 1 || maxBytes > 1048576) {
    throw new Error('Invalid intake settings');
  }
  return {folderId: folderId, requiredFields: fields, maxBytes: maxBytes};
}

function requiredFieldsPresent_(value, fields) {
  return fields.every(function (key) {
    if (!Object.prototype.hasOwnProperty.call(value, key)) return false;
    var field = value[key];
    return field !== null && (typeof field !== 'string' || field.trim().length > 0);
  });
}

function serializePayload_(value) {
  if (!value || Array.isArray(value) || typeof value !== 'object' || !Object.keys(value).length) {
    throw new Error('Object required');
  }
  var visited = new Set();
  var nodes = 0;
  function visit(item, depth) {
    nodes += 1;
    if (nodes > 10000 || depth > 40) throw new Error('Payload too complex');
    if (item === null || typeof item === 'boolean' || typeof item === 'string') return;
    if (typeof item === 'number' && Number.isFinite(item) && !Object.is(item, -0)) return;
    if (typeof item !== 'object') throw new Error('Non-JSON value');
    var array = Array.isArray(item);
    var prototype = Object.getPrototypeOf(item);
    if (!array && prototype !== null && Object.getPrototypeOf(prototype) !== null) {
      throw new Error('Plain JSON objects required');
    }
    if (visited.has(item)) throw new Error('Circular payload');
    if (Object.getOwnPropertySymbols(item).length) throw new Error('Symbol fields');
    visited.add(item);
    if (array) {
      if (Object.keys(item).length !== item.length) throw new Error('Sparse or extended array');
      for (var i = 0; i < item.length; i += 1) {
        if (!Object.prototype.hasOwnProperty.call(item, i)) throw new Error('Sparse array');
        var element = Object.getOwnPropertyDescriptor(item, String(i));
        if (element.get || element.set) throw new Error('Accessor field');
        visit(element.value, depth + 1);
      }
    } else {
      Object.getOwnPropertyNames(item).forEach(function (key) {
        var descriptor = Object.getOwnPropertyDescriptor(item, key);
        if (descriptor.get || descriptor.set || !descriptor.enumerable) throw new Error('Non-JSON field');
        visit(descriptor.value, depth + 1);
      });
    }
    visited.delete(item);
  }
  visit(value, 0);
  var result = JSON.stringify(value, null, 2);
  // UTF-8 size is checked after serialization. This is an early hard ceiling.
  if (result.length > 1048576) throw new Error('Payload too large');
  return result;
}


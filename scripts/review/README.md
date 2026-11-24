# Client Review Workflow

Implementación local de las cinco capas de la milestone: solicitudes e identidad,
servicio de decisiones, formulario/email, reprocesamiento y bulk incremental.
La puesta en servicio sigue pendiente de dominio HTTPS, cuenta remitente/destinatario,
autorización Gmail de envío. El catálogo RAS usa mapping_rules.xlsx por indicación
del usuario.

## Configuración de catálogo

La fuente por defecto es `data/master/mapping_rules.xlsx`, autorizada por el usuario
para el flujo RAS. Se leen los destinos Property de Rules y los Property_Code de
Allocations. Esta asignación expresa pertenencia al catálogo operativo RAS; no
pretende inferir propiedad legal a partir del archivo, que no tiene esa columna.

El importador asigna un UUID una sola vez a cada destino y lo guarda en
review_properties. Reimportar, reiniciar o reordenar filas conserva los IDs. Los
alias no son IDs: CAST CAPITAL señala dos edificios distintos y ambos se conservan.
Una referencia inequívoca como Office se resuelve mediante su regla a Cory Mgmt Corp.
No se fusionan por similitud variantes de nombres/direcciones, incluyendo ZIP distinto.
La versión inspeccionada produce 27 destinos distintos después de resolver Office.

Cada importación conserva el hash del archivo, hojas/filas, destinos, IDs y base de
autorización en audit_events. Los destinos retirados se desactivan sin borrar historia;
si reaparecen recuperan el ID. Quitar y añadir destinos en la misma edición se bloquea
para revisar posibles renombres y evitar reemplazar identidades silenciosamente.
No se modifica el libro ni sus reglas contables.

`catalog-inspect` lee ese libro sin modificarlo y muestra destinos y alias ambiguos:

```powershell
python -m scripts.review --database C:/estado/ledger.db catalog-inspect --workbook data/master/mapping_rules.xlsx
```

Para importar en un ledger previamente migrado:

```powershell
python -m scripts.review --database C:/estado/ledger.db catalog-import
```

El pipeline lo hace automáticamente al activar review. Solo el flujo RAS puede usar
el formato legacy Rules/Allocations. Para otros catálogos, el cargador acepta JSON
o una hoja `ReviewProperties` del mismo XLSX con columnas
exactas `property_id, company, name, accounting_code, active`. El booleano active
debe ser real. No se aceptan fórmulas como identidades. También puede mantenerse
un catálogo JSON aprobado separado, sin editar las reglas vigentes:

```json
[
  {"property_id":"stable-property-id","company":"RAS","name":"Property label","accounting_code":"Exact AppFolio property value","active":true}
]
```

`accounting_code` debe coincidir con el valor que acepta el bulk actual, aunque sea
un nombre completo. El ID es independiente de esa presentación. Importaciones
posteriores pueden cambiar name/active, pero no reasignar el ID a otra compañía o
código. Para desactivar una propiedad hay que incluirla con active=false; omitirla
no la borra. No cambiar la identidad de decisiones históricas.

## Activación del pipeline

Respaldar consistentemente el ledger antes de migrar. Estado y secretos fuera de
OneDrive. No crear una segunda copia de producción para servir el formulario:
WSGI, pipeline y worker deben compartir el mismo ledger local en el mismo host.
SQLite sobre un filesystem de red no forma parte de este despliegue.

Guardar un archivo de configuración sin secretos:

```json
{
  "creation_key": "amex-current-property-review-v1",
  "company": "RAS",
  "recipient": "client@example.com",
  "expires_at": "2026-10-15T00:00:00+00:00",
  "catalog_path": "C:/ruta/rentify-ai/data/master/mapping_rules.xlsx"
}
```

Son ejemplos; configurar destinatario y expiración reales. Se puede omitir
catalog_path para usar el mapping_rules.xlsx configurado del proyecto. Asignar su ruta a
`RENTIFY_REVIEW_CONFIG` y ejecutar `python run_pipeline.py`. El ejecutor aplica la
migración 0007, crea el request desde transactions.id y encola el email. Repetir
la ejecución reutiliza el request y procesa submissions nuevas aun si la ingestión
ya estaba cacheada. No cambia el fingerprint ni borra registros de corridas.

Con requests activos, el informe incluye `client_review` e
`incremental_batch_gates`; el HTML histórico puede seguir en audit y no representa
el estado del formulario. Reprocesar respuestas no crea CSV: las nuevas allocations
elegibles quedan en `INCREMENTAL_BATCH_PENDING_AUTHORIZATION`. Sólo una autorización
administrativa explícita puede crear un batch incremental interno. Los CSV previos no
se consolidan ni se vuelven a importar.

## Gmail

El proveedor por defecto es Gmail API. La ingestión existente usa gmail.readonly;
su token no autoriza enviar. El nuevo adaptador usa un token independiente con
gmail.send. No cambia ni elimina `token.json` ni `credentials.json` del proyecto.

Usa las dependencias Google ya empleadas por fetch_emails: google-api-python-client,
google-auth y google-auth-oauthlib. Autorizar explícitamente desde el host de operación:

```powershell
python -m scripts.review --database C:/estado/ledger.db gmail-authorize --credentials C:/secrets/client.json --token C:/secrets/review-gmail.json
```

Ese comando abre OAuth interactivo y guarda un archivo nuevo; nunca se invoca
automáticamente desde el servidor o worker. Configurar:

- `RENTIFY_GMAIL_TOKEN_FILE`: token independiente, con permisos restringidos al operador.
- `RENTIFY_REVIEW_SENDER`: dirección Gmail o alias autorizado.
- `RENTIFY_REVIEW_EMAIL_PROVIDER`: gmail (por defecto).
- `RENTIFY_REVIEW_SECRET`: secreto aleatorio externo de al menos 32 bytes.
- `RENTIFY_REVIEW_ORIGIN`: origen HTTPS público, sin ruta.
- `RENTIFY_REVIEW_DATABASE`: ledger de la corrida AMEX.

### HMAC de receipts incrementales en Windows

El consumidor de receipts incrementales no lee su HMAC desde variables de
entorno, `.env`, argumentos, SQLite ni archivos del repositorio. Lee una Generic
Credential del usuario Windows que ejecuta el consumidor:

- Target: `Rentify.IncrementalReceiptHmac.v1`
- Persistencia: local de esa cuenta Windows, resistente a reinicios.
- Codificación: bytes UTF-8 de un secreto de al menos 32 bytes.

Antes de crear un secreto, se puede comprobar únicamente la disponibilidad, sin
mostrar ningún valor:

```powershell
python -m scripts.review --database C:/estado/ledger.db incremental-credential-status
```

El comando de provisión solicita el secreto sin eco y requiere una confirmación
explícita en la línea de comandos. No usar `cmdkey`, pipes, historial de shell ni
argumentos para transportar el secreto:

```powershell
python -m scripts.review --database C:/estado/ledger.db provision-incremental-credential --confirm-write
```

Tras una confirmación independiente para la escritura sensible, ese mismo valor
se configura en Apps Script como Script Property
`INCREMENTAL_RECEIPT_HMAC_SECRET`. La propiedad se escribe manualmente en Project
Settings y nunca se añade al paquete sincronizado. La verificación posterior usa
el vector Unicode compartido y un receipt firmado; no imprime ni compara el
secreto directamente.

El adaptador SMTP TLS también está disponible con provider=smtp y variables
RENTIFY_SMTP_HOST/PORT/USER/PASSWORD; no es el proveedor elegido para este proyecto.

### Runbook G3 — receipt controlado, sin efectos financieros

G3 no es una autorización financiera ni una autorización para G4. Requiere una
autorización operativa separada, limitada a generar **un** receipt nuevo y a leerlo
dos veces con `intake-drive-receipt`. La autorización no permite enviar correos,
ejecutar workers, pasar un CSV de AppFolio, autorizar un batch ni publicar un CSV.
En particular, no ejecutar `process`, `work-once`, `send`,
`authorize-incremental-batch`, `publish_incremental`, `run_pipeline` ni comandos
de bulk durante este procedimiento.

**Guard G3 impuesto por código:** para manifests incrementales,
`intake-drive-receipt` deriva primero la decisión semántica con
`prepare_receipt` y, antes de `ReviewService.submit`, exige que cada respuesta
sea `PENDING` y que su campo Property esté vacío. Un Property no vacío se rechaza
incluso si una nota hiciera que la lógica general lo conservara como `PENDING`.
El guard sólo se activa tras validar el report type reservado, los campos de
autorización, `request_id`, hash del manifest y HMAC; un receipt degradado o
fabricado se rechaza antes de cualquier mutación del ledger.

Antes de solicitar esa autorización, conservar el manifest congelado y capturar una
línea base inmutable con: salida de `status`, listado con hash y fecha de todos los
CSV bajo el directorio de evidencia, y los siguientes conteos del ledger para el
`request_id` incremental: `review_submissions`, `client_decisions` por decisión,
`review_jobs`, `review_decision_allocations`, `review_incremental_batch_events` y
`export_batches`. Registrar también que la transacción 62 está entre los 29 items y
que todas las opciones del formulario de control serán `Pending` (campo Property
vacío, sin asignaciones accionables).

Una vez autorizada exclusivamente G3, el operador debe hacer lo siguiente:

1. Generar una sola recepción nueva desde el bridge desplegado y descargar su JSON
   de Drive a una ruta de auditoría nueva. No reutilizar receipts rechazados ni
   reenviar el formulario.
2. Ejecutar una sola ingesta, sin parámetro AppFolio:

   ```powershell
   python -m scripts.review --database C:/estado/ledger.db intake-drive-receipt `
     --receipt C:/evidencia/receipt_nuevo.json `
     --manifest audit/amex_e2e_20260923/incremental_request_v1/request_manifest.json
   ```

   Para un receipt de 29 `Pending`, el único cambio permitido de la primera lectura
   es la evidencia administrativa: una `review_submission`, 29 `client_decisions`
   de tipo `PENDING`, la auditoría correspondiente y el cambio del request a
   `PARTIALLY_SUBMITTED`. Debe informar `accepted: 0` y no puede crear un
   `review_job`, allocations, gates incrementales, batches ni CSV.
3. Ejecutar exactamente el mismo comando una segunda vez con el mismo archivo. El
   resultado debe ser idéntico al de la primera lectura. No debe cambiar la versión
   del request ni aumentar ningún conteo: esta es la prueba de idempotencia y de
   recuperación tras interrupción. Si la primera ejecución se interrumpe, nunca se
   vuelve a enviar el formulario; se reintenta únicamente esta misma lectura.
4. Repetir la captura de evidencia y comparar con la línea base. Se acepta solamente
   la delta administrativa indicada en el paso 2. Deben permanecer en cero para ese
   `submission_id`: `review_jobs`, `review_decision_allocations` y
   `review_incremental_batch_events`; el listado y hashes de CSV deben ser idénticos.
   No se debe abrir ni importar nada en AppFolio.

Si cualquiera de esas condiciones falla, detenerse, conservar el receipt y las dos
capturas de evidencia, y no invocar ningún worker ni comando de autorización. El
resultado G3 debe archivarse con el receipt, manifest SHA-256, `request_id`, salida
de ambas lecturas y comparación antes/después. Sólo una autorización posterior,
independiente y explícita, puede habilitar G4 o una transacción financiera.

## Servidor y worker

El callable WSGI es `scripts.review.wsgi:application`. Configurar un servidor WSGI
y gateway HTTPS en el host que tiene el ledger. El gateway debe establecer el
esquema WSGI https únicamente para tráfico HTTPS verificado; el código no confía
ciegamente en X-Forwarded-Proto. Omitir o redactar queries en todos los access logs,
incluyendo gateway, CDN y monitoreo. No instalar analytics en el formulario.
Configurar límites de tiempo y tamaño en el servidor, además del límite de 1 MiB
del endpoint. REMOTE_ADDR debe provenir del servidor o proxy confiable.

El enlace se intercambia por cookie Secure/HttpOnly/SameSite=Strict de una hora,
limitada al request y a su versión de token. El redirect elimina la query. El
formulario aplica CSRF, CSP, no-referrer y no-store. Abrir el enlace no lo consume.
Una nueva sesión en el mismo navegador reemplaza la anterior. Las decisiones
aceptadas sobreviven a la expiración o revocación del enlace.

Ejecutar periódicamente `work-once` mediante el supervisor del despliegue:

```powershell
python -m scripts.review --database C:/estado/ledger.db work-once --appfolio C:/fuentes/vendor_ledger.csv
```

Lee y valida AppFolio, entrega emails encolados por Gmail, aplica decisiones y
concilia; nunca crea un CSV incremental. La política del supervisor determina la
latencia; no se inicia un servicio al importar módulos.
El archivo AppFolio debe ser el libro completo verificado para el período. Un fallo
de lectura nunca se sustituye por una lista vacía. `process --appfolio ...` permite
reprocesar sin enviar correos y con una fuente actualizada, sin publicar batches.
El guard de entradas modificadas del pipeline general sigue vigente.

Una vez revisada la evidencia y con autorización financiera explícita, publicar un
único gate pendiente exige responsable y motivo:

```powershell
python -m scripts.review --database C:/estado/ledger.db authorize-incremental-batch INCREMENTAL_GATE_ID --responsible "Nombre" --reason "Autorización documentada"
```

El comando verifica el snapshot congelado y que no exista reserva previa, crea un
batch interno una sola vez y conserva eventos inmutables `AUTHORIZED` y
`PUBLISHED_INTERNAL`. Reintentar el mismo gate devuelve el mismo resultado. Esto no
autoriza copiar a `data/clean` ni importar en AppFolio.

`status` muestra solicitudes y trabajos; `revoke REQUEST_ID` invalida enlaces y
sesiones; `send REQUEST_ID` entrega una solicitud concreta. Si el proveedor pudo
haber recibido un envío antes de un error, queda UNCERTAIN (o SENDING si el proceso
murió). Consultar Gmail antes de `send REQUEST_ID --retry-uncertain`; no se reenvía
silenciosamente. La aceptación de Gmail no acredita lectura ni entrega al inbox.

## Recuperación y límites de la primera entrega

Una submission confirma payload, decisiones, auditoría y trabajo en una transacción.
El worker aplica y concilia cada trabajo bajo el mismo bloqueo SQLite. Un fallo
revierte sus efectos contables y conserva las decisiones; FAILED se reintenta.
Una reserva creada por un gate autorizado se recupera desde su snapshot sin volver a
reservar. Ningún worker o reprocesamiento puede crear una reserva por sí mismo.
La concurrencia se serializa por base de datos; mantener pequeños los requests.

El servidor acepta ASSIGN_PROPERTY, SPLIT y PENDING. No permite editar proveedor,
GL, importe, fecha o compañía, ni crear proveedores. El catálogo y creación de
requests son operaciones del servidor. submitted_by distingue destinatario previsto,
nombre declarado y acceso por enlace; no asegura identidad personal verificada.

Se revisan transacciones completas aún sin dividir. Transacciones ya divididas
requieren revisión del analista. Los splits nuevos usan enteros, resto mayor y
desempate por property_id; créditos conservan signo y se rechazan fracciones cero.
Un posible match AppFolio por el importe original antes del split mantiene las
fracciones en revisión para evitar doble importación. Los otros flags del plan
también permanecen bloqueados, incluso después de CLOSED.

La integración preserva las decisiones AMEX existentes, sin ampliar sus autorizaciones.
Una misma transacción con referencia bancaria conserva ID al reingestar otro archivo.
Sin referencia bancaria no se deduplican archivos diferentes por similitud; cambiar
el archivo continúa sujeto al guard de revisión del pipeline.

## Verificación

`python -m pytest -q` ejecuta regresiones y pruebas del workflow en bases temporales.
El escenario de 33/29/4 usa datos sintéticos: una de las 29 aceptadas conserva un
bloqueo GL, 28 llegan al primer nuevo bulk, las cuatro pendientes se conservan,
y una respuesta posterior genera un batch adicional sin alterar el anterior.
Se prueban reinicios, rollback del worker, reintentos, concurrencia, membresía,
campos protegidos, créditos, redondeo, CSRF, revocación y entrega simulada.

Estas pruebas no certifican envío real Gmail, aceptación de AppFolio ni despliegue
HTTPS. La Definition of Done de la milestone permanece abierta hasta verificar
el recorrido real en el entorno configurado.

Verificación local realizada: 185 pruebas y 7 subtests del repositorio pasaron,
incluido email simulado → enlace → sesión → submission de 33/29/4 → reinicio →
worker → gate pendiente → autorización explícita → CSV incremental. La comprobación adicional con el archivo AMEX real,
en una base aislada, se detuvo en el guard existente: las decisiones de
`confirmed_amex_decisions.json` no corresponden al archivo actual. No se omitió
ese control ni se modificaron las confirmaciones. Resolver esa discrepancia es
otro requisito antes de certificar el recorrido con el lote real.

El importador se comprobó además con mapping_rules.xlsx real en una base temporal:
27 destinos, mismos IDs tras cerrar/reabrir la base, reimportación sin duplicados
y hash del XLSX sin cambios. El catálogo se aplica al ledger operativo al activar
el review o ejecutar catalog-import contra ese ledger.
# Resolución de GL opt-in

`vendor_gl.py` lee `vendor_directory` y `gl_accounts` del diccionario autorizado
y los hints GL explícitos de `mapping_rules.xlsx`. Prioridad: GL del cliente,
regla autorizada, default del proveedor, excepción. Usa coincidencias exactas y
aliases ya autorizados, sin fuzzy matching. Una identidad ambigua mantiene
REQUIRES_VENDOR; un GL ausente o inválido mantiene REQUIRES_GL.

`gl_reprocessing.reprocess_gl` aplica la política sólo a allocations en revisión
que ya tienen una decisión del cliente aplicada. Recibe directorio, snapshot de
facturas completo, IDs explícitos y `gl_inputs` opcionales con `client_gl` /
`rule_gl` más `client_reference` / `rule_reference`. El llamador es una capa
confiable, nunca campos sin validar de un POST. No se modifica el formulario.

La migración 0008 almacena evidencia inmutable, `gl_source`, discrepancias y
resultado. El replay es idempotente. La conciliación sigue siendo obligatoria.
Un GL existente sin fuente se conserva y requiere atribución antes de modificarlo.
No hay activación automática en producción.

Para reproducir la prueba AMEX en una nueva copia aislada:

```text
python -m scripts.review.validate_gl_e2e --source-e2e audit/amex_e2e_20260923 --output audit/NUEVA_VALIDACION --dictionary data/raw/rentify_entity_dictionary.xlsx --rules data/master/mapping_rules.xlsx
```

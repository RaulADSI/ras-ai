# G4 — Controlled Financial Resolution & Export

Estado: especificación de la siguiente milestone. No autoriza conexión, carga ni
consulta de AppFolio. Rentify conserva la autoridad; el software conserva evidencia,
aplica únicamente decisiones explícitas y bloquea cualquier dato ambiguo.

## Propósito y límite

G3 probó que el bridge puede recibir de forma autenticada e idempotente las 29
respuestas `PENDING`, sin cambiar el estado financiero. G4 debe comprobar, sobre
ese mismo conjunto congelado, que una decisión humana de propiedad se conserva,
se reprocesa contra clasificaciones verificadas y sólo llega a un candidato de
exportación si supera todos los controles financieros.

No forma parte de G4:

- abrir AppFolio, enviar un CSV o confirmar una importación;
- inferir una propiedad desde texto libre, similitud o una respuesta incompleta;
- modificar importe, fecha, moneda, vendor, GL, compañía o fuente bancaria desde
  el formulario de resolución;
- volver a reservar, combinar o sobrescribir un batch o CSV histórico.

El único resultado externo posible de G4 es un CSV interno, inmutable y aún no
importado. Su uso posterior requiere una autorización humana independiente.

## Flujo y estados

```text
29 PENDING (freeze verificable)
        |
        +-- decisión humana válida --> ASSIGN_PROPERTY / SPLIT
        |                                  |
        |                                  v
        |                         reprocesamiento aislado
        |                                  |
        |           +----------------------+-------------------+
        |           v                                          v
        |    READY_TO_IMPORT                         REVIEW_REQUIRED / EXCLUDED
        |           |
        |           v
        +---- gate financiero con snapshot
                    |
                    v
              exportación interna controlada
                    |
                    v
       pendiente de autorización explícita para AppFolio (fuera de G4)
```

`PENDING` es una respuesta conservada, no una resolución. `READY_TO_IMPORT` es
una elegibilidad por allocation, no prueba de que un CSV haya sido aprobado ni
importado. `EXCLUDED` es una decisión de exclusión auditable: no debe reciclarse
automáticamente como pendiente ni como importable.

### Decisión contractual: exclusiones fuera del gate

`EXCLUDED` es una disposición humana, no un resultado del Financial Gate. Por
tanto, no entra en `QUEUED`, no crea un candidato artificial y no recibe un
resultado de gate. `ASSIGN_PROPERTY` y `SPLIT` son las únicas decisiones que
pueden producir candidatos y, tras revalidación, `READY_TO_IMPORT` o
`REVIEW_REQUIRED`.

Una exclusión sólo es válida si queda vinculada inmutablemente a la decisión,
`request_id`, transacción, `provenance_hash`, freeze, operador, timestamp, una
regla de exclusión identificable con versión y evidencia estructurada. La nota
libre no constituye una regla. Corregir una exclusión requiere una nueva decisión
vinculada a la histórica, nunca modificar o borrar la anterior.

### Regla aprobada: `AMEX_OUTSIDE_FROZEN_STATEMENT v1`

Accounting Rentify aprobó esta regla el `2026-10-16T21:08:10Z`; la aprobadora es
Melissa Ramos Barragan, Contadora. La evidencia canónica está en
`audit/amex_e2e_20260923/g4/exclusion_rules/AMEX_OUTSIDE_FROZEN_STATEMENT_v1.approval.json`
y su SHA-256 es
`4776740790f8d6a4ce9bf644b9e7f0bfa7ae4f806e7e4859a0f374678beebdf7`.

La regla permite `EXCLUDED` sólo cuando un scope de statement AMEX congelado,
registrado como `COMPLETE_VERIFIED`, está vinculado al mismo freeze y demuestra
que el `transaction_id` y su procedencia no pertenecen al statement. Una ausencia
en una extracción incompleta, un scope no registrado, una regla retirada o una
discrepancia de identidad se rechazan conservadoramente y permanecen en revisión.
La regla no afirma que el gasto sea inválido ni determina su tratamiento contable
fuera de esta ejecución de reconciliación. Retirar una regla bloquea usos futuros,
pero mantiene la evidencia histórica.

El escenario mixto de validación contiene dos candidatos evaluados (uno `READY_TO_IMPORT`
y otro `REVIEW_REQUIRED`) y una exclusión auditable independiente. Ninguna de las
tres rutas crea reservas, batches, export items ni CSV.

## G4.1 — Freeze y baseline

Antes de aceptar una decisión financiera, generar un directorio de evidencia nuevo
e inmutable. Debe contener:

1. El manifest G3 y el manifest G4 serializados de forma canónica, con SHA-256,
   `request_id`, versión y hora UTC de freeze. El manifest G4 debe tener exactamente
   29 `transaction_id` distintos y marcar cada ítem `PENDING` en el instante de freeze.
2. Un snapshot de sólo lectura del ledger: hashes del archivo de base de datos y de
   su respaldo consistente, estado de cada `review_item`, transaction/provenance,
   allocations, excepciones abiertas, decisiones, submissions y jobs.
3. Verificación explícita de que las 29 siguen `PENDING`, de que la transacción 62
   pertenece al manifest y sigue `PENDING`, y de que no existen allocations de esas
   transacciones en un estado reservado/exportado/importado.
4. Baseline de artefactos: inventario recursivo de CSV con ruta relativa, tamaño,
   SHA-256 y `mtime` UTC; `export_batches`, `export_items`, submissions, jobs,
   gates y eventos de batch. También registrar conteos y totales por moneda y por
   estado de allocation.

El comando de freeze debe abrir SQLite con `mode=ro`, rechazar una salida existente
y no crear requests, submissions, decisiones, jobs, gates, reservas, batches ni CSV.
Una segunda ejecución sobre un ledger o manifest cambiado debe crear otra evidencia;
nunca sobrescribir la baseline anterior.

La implementación disponible es `g4-freeze`. Requiere el manifest G3 que contiene
los 29 items del request incremental y un directorio de salida aún inexistente:

```powershell
python -m scripts.review --database C:/estado/ledger.db g4-freeze `
  --g3-manifest audit/amex_e2e_20260923/incremental_request_v1/request_manifest.json `
  --csv-root C:/ruta/rentify-ai `
  --output audit/amex_e2e_20260923/g4/freeze_20261014
```

Por defecto exige exactamente 29 items y que la transacción 62 sea `PENDING`.
No ejecuta migraciones ni usa la conexión de escritura del ledger. Produce
`g3_manifest.json`, `g4_manifest.json`, snapshots de ledger/transacciones/
allocations/decisiones/submissions/jobs/batches, `csv_inventory.json` y
`freeze_evidence.json`, cada uno con los hashes enlazados en la evidencia final.

### Invariantes de G4.1

- Los 29 IDs del manifest corresponden 1:1 a items del mismo `request_id` y a una
  procedencia canónica única.
- El hash de cada snapshot protegido coincide con el ledger en el freeze.
- La transacción 62 es una aserción de control, no un caso especial que permita
  resolverla sin la misma evidencia que las demás.
- Las diferencias respecto de G3 son evidencia administrativa permitida; cualquier
  reserva, publicación o cambio de estado financiero detiene G4.

## G4.2 — Resolución humana de las 29 asignaciones

La interfaz/contrato acepta sólo `ASSIGN_PROPERTY`, `SPLIT`, `PENDING` y una nueva
decisión explícita `EXCLUDED` si existe una razón autorizada y un responsable. Las
notas son evidencia, nunca instrucciones ejecutables.

Para cada transacción se debe elegir exactamente una salida:

| Resultado | Requisito | Efecto permitido |
| --- | --- | --- |
| `ASSIGN_PROPERTY` | property ID activo, pertenece a la compañía y decisión humana | persiste primero una decisión inmutable; después encola reprocesamiento |
| `SPLIT` | properties válidas, porcentajes exactos y centavos asignables | persiste primero la decisión/fracciones trazables; después encola reprocesamiento |
| `PENDING` / `REVIEW_REQUIRED` | falta evidencia o hay ambigüedad | conserva/bloquea; no encola exportación |
| `EXCLUDED` | regla de exclusión y motivo aprobados | registra exclusión auditable; no exporta |

El servidor debe rechazar valores ambiguos, propiedades sin compañía, propiedades
inactivas, IDs duplicados, porcentajes distintos de 100.00, fracciones de cero
centavos, decisiones concurrentes u obsoletas y cualquier campo protegido. Las
excepciones históricas se conservan; resolver propiedad no borra un bloqueo de
vendor, GL, conciliación, duplicidad o reserva previa.

La confirmación de la decisión humana y la creación del trabajo deben ser atómicas,
pero el worker no forma parte de la confirmación: si falla o queda en cola, la
decisión persiste inmutable y no se revierte. La interfaz humana nunca escribe
`READY_TO_IMPORT`; sólo el gate financiero puede asignar ese estado.

La implementación disponible recibe un payload JSON restringido y el manifest
`g4_manifest.json` congelado mediante `g4-submit`. Persiste la decisión con
`request_id`, `transaction_id`, `provenance_hash`, hash/version del freeze,
operador y timestamp, y crea sólo registros `QUEUED` para `ASSIGN_PROPERTY` y
`SPLIT`. No invoca worker, gate, reserva ni exportación.

## G4.3 — Gate financiero

Después de que el worker termine una decisión aceptada, construir un resultado por
allocation sin publicar nada. Un allocation llega a `READY_TO_IMPORT` sólo si el
gate valida de nuevo, usando datos del ledger y fuentes aprobadas:

- fecha y periodo permitido;
- importe entero en centavos, moneda y signo;
- vendor normalizado y autorizado;
- GL y cash account válidos;
- property code procedente del property ID de la decisión y perteneciente a la
  compañía correcta;
- compañía, clasificación y descripciones protegidas;
- ausencia de exclusión, excepción pendiente, match existente, duplicado,
  reserva/exportación/importación y cualquier excepción histórica abierta;
- conservación exacta de importe entre transacción y allocations, incluidos
  créditos y splits.

El gate produce un snapshot canónico por allocation, conteos y totales por moneda,
además de una razón codificada para cada fallo. Los resultados no elegibles se
mantienen `REVIEW_REQUIRED` o `EXCLUDED`; no existe fallback automático desde un
resultado incompleto hacia `READY_TO_IMPORT`.

## G4.4 — Exportación interna controlada

G4.4 es una materialización local y determinista, no una reserva ni una operación
financiera. Sólo consume `candidate_id` explícitos con un resultado G4.3.2 vigente
`READY_TO_IMPORT`; no consulta ni modifica `allocations`, `export_batches`,
`export_items` ni los mecanismos históricos de batch.

El contrato aprobado exige: selección explícita y sin duplicados; una sola moneda;
conservación exacta de centavos por candidato/split; snapshot canónico de cada fila;
responsable, motivo y confirmación explícita; bytes CSV deterministas; SHA-256,
conteo, total y ruta persistidos; y eventos append-only de intención y
materialización. Reintentar la misma selección con la misma autorización devuelve
el mismo batch y los mismos bytes. Cualquier cambio de autorización, snapshot o
archivo ya existente se rechaza.

La implementación se llama `g4-export-internal` y exige
`--confirm-internal-export`. Escribe únicamente sus tablas G4.4 de evidencia y el
CSV local indicado; no crea reservas, no marca `EXPORTED`/`IMPORTED`, no ejecuta
workers históricos y no abre AppFolio. Las pruebas se realizan en fixtures aislados;
un uso sobre el ledger operativo requiere una autorización de ejecución separada.

## G4.5 — Protocolo posterior de importación AppFolio (fuera de G4)

Una milestone posterior, y no un worker, podrá ejecutar esta secuencia con una
autorización humana específica para un batch identificado:

1. verificar SHA-256, conteo, moneda y totales del CSV contra el snapshot;
2. revisar manualmente las filas y aprobar el batch exacto;
3. importar en AppFolio;
4. verificar el resultado contra evidencia de AppFolio;
5. registrar referencia, fecha, operador y estado final sin alterar el snapshot.

Una carga fallida o incierta queda en revisión; nunca se reintenta a ciegas ni se
deduce que AppFolio está vacío por un fallo de consulta.

## Pruebas obligatorias

- Freeze de 29 items, hash reproducible con reloj fijado, 29 `PENDING` y control
  explícito de transacción 62; manifest/ledger o item alterado debe fallar.
- Baseline antes/después: G4.1 no cambia tablas financieras ni inventario de CSV.
- Las 29 decisiones humanas persisten y son idempotentes; una decisión ambigua,
  de otra compañía o con un campo protegido se rechaza atómicamente.
- Split de crédito, redondeo y conservación de centavos; no hay fracciones cero.
- Un bloqueo GL, vendor, match, exclusión o excepción histórica mantiene el
  allocation fuera de `READY_TO_IMPORT` aunque tenga property válida.
- Gate con fecha, monto, vendor, GL, property, compañía o clasificación modificados
  después del freeze debe rechazar la exportación.
- Un resultado controlado mezcla `READY_TO_IMPORT`, `REVIEW_REQUIRED` y `EXCLUDED`;
  el CSV contiene exactamente y sólo los primeros.
- Autorización duplicada, batch ya reservado, CSV alterado y reinicio entre reserva
  y publicación no pueden duplicar exportación.
- Ninguna prueba G4 invoca AppFolio ni cambia estados a `IMPORTED`.

## Definition of Done

G4 está terminada cuando, sobre la evidencia congelada de 29 pendientes, una corrida
reproducible demuestra decisiones humanas persistentes, clasificación conservadora,
gate financiero completo y un CSV interno verificable que contiene sólo allocations
elegibles. La evidencia debe permitir reconstruir cada fila hasta su transacción,
procedencia, decisión humana, validaciones y autorización de batch.

No se considera DONE por tener formulario, receipt, gate pendiente o CSV aislado.
Tampoco por una importación manual de AppFolio: esa acción queda fuera de alcance
hasta que se apruebe explícitamente la siguiente milestone.

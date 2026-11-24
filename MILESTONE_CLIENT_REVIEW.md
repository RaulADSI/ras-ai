# Client Review Workflow — from unresolved transaction to validated accounting decision

Estado: implementación local disponible y en verificación; puesta en servicio pendiente.
Operación y límites actuales: [scripts/review/README.md](scripts/review/README.md).
Prioridad: siguiente milestone de AMEX, antes de Citi y de nuevas reglas especiales.

## Objetivo y alcance congelado

Convertir movimientos pendientes en decisiones persistentes, validadas y auditables,
mediante un enlace seguro y un formulario para el cliente. El cliente no escribe,
descarga ni entrega JSON manualmente.

Flujo: AMEX → pipeline → review request → email con enlace → formulario → submission
JSON → validación → decisión persistida → reprocesamiento de afectados → conciliación
→ candidato para bulk → CSV reservado y publicado.

Las transacciones ya resueltas conservan su flujo de conciliación y exportación.
Aceptar una respuesta no garantiza que la transacción esté lista para exportar:
pueden seguir pendientes proveedor, GL u otras excepciones.

Incluye solicitudes persistentes, identidad estable, formulario, enlace con expiración
y revocación, entrega de email auditable, respuestas parciales, validación del servidor,
decisiones inmutables, reprocesamiento recuperable y exportación sin duplicados.
Guardar borradores sin enviar queda fuera de la primera entrega; una respuesta parcial
enviada sí queda persistida. Citi, resolución automática de nuevos proveedores y edición
de GL por el cliente quedan fuera del alcance.

## Base existente y cambios necesarios

| Componente actual | Integración requerida |
| --- | --- |
| `scripts/output/unresolved_properties_report.py` | Reutilizar tabla; sustituir descarga por envío al servidor y opciones por IDs de propiedad. |
| `scripts/persistence/ledger.py` | Vincular request, decisión, transacción y allocations al ledger y su auditoría. |
| Migraciones hasta `0006` | Añadir migraciones consecutivas; no editar migraciones aplicadas. |
| `scripts/reconciliation/inbox_processor.py` | Conservar inbox del analista; el cliente usa un contrato restringido, sin CLASSIFY libre ni LINK_INVOICE. |
| `scripts/reconciliation/engine.py` | Reconciliar allocations afectadas después de aplicar las decisiones aceptadas. |
| `scripts/approved_pipeline.py` | Incorporar decisiones nuevas sin devolver únicamente el informe cacheado del fingerprint. |
| `scripts/output/bulk_bill_generator.py` | Mantener reservas e instantáneas inmutables; publicar nuevos candidatos sin reexportar allocations anteriores. |

El `data-id` del HTML actual es `provenance_hash`, calculado a partir de archivo,
hoja y fila. No debe asumirse que identifica establemente la misma transacción en
archivos distintos. Usar `transactions.id` como identidad persistida y conservar
`transaction_provenance` para rastrear el origen. Si hace falta un ID público opaco,
persistir una correspondencia única con esa identidad; nunca regenerarla por corrida.
Sin referencia bancaria no fusionar cargos similares automáticamente.

El catálogo debe proporcionar IDs estables y pertenencia explícita a compañía.
El selector actual solo carga nombres; no basta para validar esa pertenencia.
Un código ambiguo o sin compañía bloquea la selección hasta corregir el catálogo.

## Modelo persistente propuesto

| Entidad | Datos mínimos |
| --- | --- |
| `review_request` | ID, corrida origen, compañía, moneda, estado, versión, cantidad y total original en centavos, destinatario, created/sent/submitted/closed/expires timestamps UTC. |
| `review_request_item` | ID, request ID, transaction ID, allocations afectadas y versión esperada, tipo de revisión, campos permitidos, estado, snapshot protegido. Unicidad por request/transacción/tipo. |
| `review_submission` | ID idempotente, request ID, hash del payload normalizado, payload aceptado, identidad declarada y contexto de acceso, timestamp del servidor. |
| `client_decision` | ID, submission ID, request/item/transaction IDs, ASSIGN_PROPERTY/SPLIT/PENDING, property ID o allocations, notes, submitted_by, submitted_at, source=CLIENT_FORM. Inmutable. |
| Trabajos y auditoría | Entrega de email, reprocesamiento, reintentos, errores, versión aplicada y enlace a decisión/exportación. |

Los totales originales no cambian con respuestas parciales. Los totales pendientes,
aceptados y elegibles se calculan aparte, siempre por moneda y transacción única.

Estados del request: DRAFT → SENT → PARTIALLY_SUBMITTED → SUBMITTED → CLOSED;
EXPIRED y REVOKED bloquean nuevos envíos. SENT requiere confirmación del proveedor
de correo. Un fallo de entrega queda registrado y permite reintento.

Un envío con pendientes mantiene PARTIALLY_SUBMITTED. SUBMITTED significa que todos
los items tienen respuesta accionable aceptada; CLOSED, que el reprocesamiento terminó,
aunque haya generado otras excepciones. Registrar procesamiento por separado como
QUEUED/RUNNING/SUCCEEDED/FAILED. No usar el estado del request como elegibilidad contable.
PENDING u omisión no resuelven el item. Cada envío parcial aceptado encola sus afectados.

## Formulario y contrato

Mostrar fecha, importe, moneda, vendor original, compañía y referencia de transacción
como solo lectura. Permitir únicamente Property, Notes, asignaciones estructuradas
para Split y Pending. GL y demás campos contables provienen del servidor.
Las notas de texto libre nunca se interpretan automáticamente como un split.

Ejemplo de contrato propuesto; IDs ilustrativos:

```json
{
  "submission_id": "opaque-unique-id",
  "review_request_id": "opaque-request-id",
  "request_version": 1,
  "responses": [
    {
      "transaction_id": 123,
      "decision": "SPLIT",
      "allocations": [
        {"property_id": "LRMM", "percentage": "50.00"},
        {"property_id": "HAVANA", "percentage": "50.00"}
      ],
      "notes": "Split equally"
    }
  ]
}
```

ASSIGN_PROPERTY requiere solo property_id y notes opcional; SPLIT requiere allocations
y notes opcional; PENDING admite solo notes opcional. Rechazar campos desconocidos,
campos protegidos y combinaciones incompatibles. submitted_at y source se fijan en servidor.
Un enlace portador acredita acceso al request, no identidad personal verificada:
submitted_by debe distinguir destinatario previsto, nombre declarado y método de acceso.

## Validación y seguridad

En una transacción de base de datos validar request activo, token, compañía, versión,
pertenencia de cada transacción, estado aún revisable y ausencia de reservas/exportaciones
que impidan modificación. Validar propiedades activas de la compañía, duplicados de
transacciones y propiedades del split, y permisos del tipo de revisión.

Porcentajes positivos con precisión definida de dos decimales, sumando exactamente
100.00 sin floats. Distribuir centavos por resto mayor, desempate por property_id,
preservando importe y signo incluso para créditos. No crear fracciones de cero centavos;
rechazar divisiones que las produzcan. Conservar vínculo de cada fracción a su decisión.

Cada submission es atómica: una respuesta inválida rechaza el envío completo con errores
por fila. Repetir el mismo submission_id y contenido devuelve el resultado original;
reutilizarlo con contenido distinto falla. Control de versión y bloqueo transaccional
evitan aceptar respuestas obsoletas o concurrentes. La consulta del resultado de un
reintento exige acceso autorizado y no vuelve a aplicar decisiones.

Enlace `/review/{id}?token={signed_token}` limitado a ese request, con expiración,
revocación y secreto externo al código. Permitir reutilización controlada para parciales;
no consumirlo al abrir el enlace, pues el correo puede inspeccionarlo automáticamente.
HTTPS obligatorio al desplegar; no registrar tokens en logs, auditoría o analytics.
Intercambiar token por sesión restringida y retirar la query de la navegación;
cookies Secure/HttpOnly/SameSite, protección CSRF, Referrer-Policy no-referrer y
Cache-Control no-store. Escapar texto del cliente y limitar tamaño de payload e intentos.

## Persistencia, recuperación y bulk

Confirmar decisiones, auditoría y trabajo de reprocesamiento en la misma transacción.
El worker puede reintentar sin duplicar decisiones ni allocations. Aplicar la propiedad
o split conservando los campos protegidos del ledger y volver a validar clasificación
y conciliación con las fuentes apropiadas. Una consulta de AppFolio fallida nunca
equivale a un libro vacío.

Usar READY_TO_IMPORT como estado contable existente para candidatos elegibles;
BULK_CANDIDATE describe esa etapa, no requiere renombrar los estados del ledger.
Reservas e importaciones previas quedan excluidas. El CSV adicional contiene únicamente
nuevas allocations elegibles: no sobrescribir ni consolidar ciegamente un CSV ya publicado.
El informe final enlaza los lotes previos y nuevos y distingue exportado de importado.

## Entregas y criterios de aceptación

1. Persistencia e identidad: migración, catálogo por compañía y creación idempotente
   del request desde pendientes reales; reiniciar conserva items, IDs y totales.
2. Servicio de decisiones: contrato estricto, parciales, concurrencia, idempotencia,
   auditoría y splits exactos, con pruebas usando bases temporales.
3. Enlace, formulario y email: cliente responde sin JSON manual, recibe confirmación
   de persistencia y puede consultar pendientes. Probar expiración, revocación,
   errores por fila, token de otro request y reintentos de entrega.
4. Reprocesamiento y exportación: recuperar un fallo después del commit de decisiones;
   comprobar conciliación, conservación de importes y ausencia de doble exportación.
5. Prueba integral AMEX: request de 33 pendientes, 29 asignaciones aceptadas y cuatro
   Pending persisten tras reiniciar. Solo las aceptadas que superen los demás controles
   aparecen en un nuevo bulk; 29 respuestas no implican necesariamente 29 elegibles.

Pruebas negativas obligatorias: transacción ajena, propiedad de otra compañía,
transacción ya resuelta/reservada, payload con amount/vendor/date/GL/company,
IDs repetidos, suma distinta de 100%, porcentajes inválidos, versiones obsoletas,
envíos simultáneos y submission_id reutilizado con contenido distinto.
Verificar créditos y redondeo, trazabilidad AMEX → decisión → allocation → snapshot CSV,
y que las regresiones del pipeline aprobado sigan pasando.

La milestone se completa con el recorrido integral funcionando y recuperable,
incluida entrega del enlace en un entorno configurado; un HTML y un email aislados
no cumplen la definición de terminado. Host HTTPS, proveedor de correo, destinatarios,
secreto y catálogo validado son configuraciones necesarias para puesta en servicio.

## Extensión prevista

Persistir review_type y campos permitidos para UNRESOLVED_PROPERTY,
UNRESOLVED_VENDOR, NEW_VENDOR_REQUIRED, GL_REVIEW, SPLIT_REQUIRED y OTHER_REVIEW.
La primera entrega habilita asignación de propiedad, split y pending; los otros tipos
conservan sus bloqueos y requieren políticas futuras. Añadir un tipo no concede al
cliente permiso para modificar vendor, GL ni crear proveedores.

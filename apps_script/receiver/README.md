# Google Apps Script: recepción HTTPS y evidencia JSON

Estado: receptor y transporte implementados localmente; integración y despliegue
pendientes de acceso al proyecto existente. No se ha cerrado la milestone.

La Web App solo recibe datos, valida su estructura, identifica la recepción y
guarda JSON en Drive. No importa módulos Python ni toca catálogo, ledger,
conciliación, proveedores, GL o Gmail. Un resultado success=true significa que
la evidencia fue guardada y releída correctamente; no autoriza una decisión financiera.

## Proyecto y destino identificados

- [Despliegue indicado por el usuario](https://script.google.com/a/macros/rentify.live/s/AKfycbx5fjwYdZrUYS5PmE_JBYS6Btp9hxB5imEq22I5MAtUzkwotwW_5_lghzHiznvsC-v4Yw/exec).
- Carpeta indicada: `1nBm4dZtQ4pvmdl6qYw4eAQm6cp-xjgZr`.
- [Carpeta de destino](https://drive.google.com/drive/folders/1nBm4dZtQ4pvmdl6qYw4eAQm6cp-xjgZr).
- URL del editor, script ID y cuenta propietaria: pendientes.
- Modelo de acceso autorizado: pendiente. El manifiesto local parte de MYSELF.
- La navegación real redirigió al login de Google; aún no se inspeccionó el formulario.

El deployment ID incluido en /exec no es el script ID utilizado por el editor o
clasp. No se inventó un script ID ni se creó otro proyecto. `deployment.json`
registra los datos conocidos y las verificaciones todavía pendientes, sin secretos.

## Archivos

| Archivo | Función |
| --- | --- |
| Code.gs | Rutas de presentación, `procesarFormulario`, bridge incremental y helpers privados terminados en `_`. |
| Index.html / IndexLegacy.html | Copias byte-a-byte del formulario histórico remoto de 33 filas. |
| IndexIncremental.html | Formulario local de 29 filas que envía solo `property` y `notes`. |
| Transport.html | Función de transporte google.script.run, sin markup visible ni CSS. |
| appsscript.json | Copia del manifiesto remoto: V8, zona horaria y ejecución como usuario que despliega. |
| deployment.json | Registro de configuración y evidencia de despliegue. |

`IndexLegacy.html` se conserva byte-a-byte frente al snapshot remoto. La ruta
sin parámetros sirve esa interfaz histórica; `?flow=incremental` sirve
`IndexIncremental.html`. La selección de interfaz no concede autoridad para
aceptar una revisión incremental.

## Configuración en Script Properties

Configurar estas propiedades en el proyecto de destino:

| Nombre | Valor |
| --- | --- |
| SUBMISSIONS_FOLDER_ID | `1nBm4dZtQ4pvmdl6qYw4eAQm6cp-xjgZr` |
| MAX_PAYLOAD_BYTES | `262144` (256 KiB de payload JSON UTF-8 serializado) |
| REQUIRED_FIELDS_JSON | Array JSON no vacío con los nombres exactos de los campos obligatorios del formulario original. |

La ruta incremental no usa esas propiedades como autoridad. Cuando se habilite
en una revisión posterior, requerirá además estas propiedades independientes:

| Nombre | Uso |
| --- | --- |
| INCREMENTAL_REQUEST_ID | UUID del request incremental congelado. |
| INCREMENTAL_MANIFEST_SHA256 | SHA-256 del manifiesto incremental congelado. |
| INCREMENTAL_AUTHORIZED_ITEMS_JSON | Las 29 identidades autorizadas: `provenance_hash`, `source_row`, `amount_cents`. |
| INCREMENTAL_RECEIPT_HMAC_SECRET | Secreto de al menos 32 bytes para firmar receipts incrementales; nunca se expone al navegador ni se registra. |

El bridge incremental construye el tipo reservado
`incremental_property_assignment_response` y una firma HMAC sobre su request,
manifiesto, envelope del receipt y respuestas reconstruidas. `procesarFormulario()`
rechaza ese tipo reservado; el intake Python acepta ese contrato únicamente
después de verificar la firma mediante
`RENTIFY_INCREMENTAL_RECEIPT_HMAC_SECRET`. Ambos secretos deben configurarse
por un gestor seguro, tener el mismo valor y no aparecer en archivos, logs,
SQLite ni receipts. Los receipts históricos continúan usando
`property_assignment_response` sin esa firma.

La lista de campos se completará después de inspeccionar Index.html; no se
presupone un contrato contable. Son claves de primer nivel; solo se comprueba
presencia y valor no nulo ni texto vacío. Cero y false son valores válidos.
El resto del objeto se preserva sin interpretar campos, porcentajes o propiedades.
La configuración incompleta devuelve INTERNAL_ERROR y no crea archivos.

Solo se admiten objetos JSON no vacíos. Se rechazan tipos que JSON transformaría
silenciosamente, referencias circulares, getters, arrays dispersos, números no
finitos y estructuras excesivamente profundas/grandes. Las cadenas no se recortan
ni normalizan. Los textos Unicode y caracteres especiales se preservan.

El receptor usa exactamente la carpeta configurada, nunca la raíz de Drive como
fallback. No cambia permisos de archivos o carpetas. Verificar la cuenta ejecutora,
permisos de escritura y que el ID corresponde a la carpeta submissions elegida.

## Contrato de evidencia

Cada invocación válida genera un UUID nuevo. El nombre usa timestamp UTC y UUID:
`submission_yyyyMMdd_HHmmss_<uuid>.json`.

El archivo contiene metadatos de recepción y el formulario intacto bajo payload:

```json
{
  "schema_version": 1,
  "submission_id": "UUID generado por el servidor",
  "received_at": "2026-09-23T14:45:12.000Z",
  "payload": {
    "campo_del_formulario": "valor original"
  }
}
```

Los metadatos no se insertan en el objeto recibido ni reemplazan un submission_id
que el cliente ya haya incluido: ese ID del cliente permanece dentro de payload.
Para verificar el envío, comparar el objeto original con `document.payload`.

Respuesta de éxito, después de crear y releer el archivo:

```json
{
  "success": true,
  "submission_id": "UUID generado por el servidor",
  "file_name": "submission_20260923_144512_UUID.json",
  "received_at": "2026-09-23T14:45:12.000Z"
}
```

Errores del servidor: VALIDATION_ERROR, PERSISTENCE_ERROR o INTERNAL_ERROR,
siempre con success=false y message. El transporte añade TRANSPORT_ERROR si no
recibe una respuesta interpretable. No se devuelven trazas ni mensajes privados de Drive.

Se realiza una sola llamada createFile por recepción, bajo un script lock y con
comprobación de colisión de nombre. No se actualizan, sobrescriben ni borran archivos.
Dos envíos iguales producen dos IDs y dos archivos independientes.

Si Drive o la conexión fallan después de intentar escribir, la recepción puede
existir aunque no se pueda confirmar. Se devuelve persistence_unknown=true y,
si están disponibles, submission_id y file_name. Buscar esa evidencia antes de
reenviar. No hay reintentos automáticos: otro envío crea una nueva recepción.
Esta limitación de confirmación remota no se presenta como éxito falso ni como
garantía de ausencia de archivo.

## Integración de Index.html sin cambiar el diseño

1. Recuperar y guardar el Index original y sus dependencias, junto con Code.gs actual.
2. Revisar sus campos obligatorios, serializador y handler de envío existente.
3. Insertar el bloque script de Transport.html en Index sin cambiar HTML visual,
   CSS, layout, nombres de campos ni serialización. doGet usa createHtmlOutputFromFile,
   por lo que no evalúa includes con scriptlets de plantilla.
4. En el handler existente, reemplazar únicamente la llamada al backend por:

```javascript
const resultado = await enviarFormularioAppsScript(formulario);
if (resultado.success) {
  // Mostrar en el componente de estado ya existente el submission_id recibido.
  // El mensaje debe indicar recepción guardada, no decisión contable aprobada.
} else {
  // Usar el componente de error existente y textContent, nunca innerHTML.
  // Con persistence_unknown=true, no reenviar automáticamente.
}
```

Conservar el preventDefault y la protección contra doble clic del handler original;
si faltan, añadirlos a ese mismo handler, sin registrar otro listener que duplique
el envío. Deshabilitar temporalmente su botón mientras está en curso y restaurarlo
al terminar. El transporte no toca el DOM ni crea campos. No convertir FormData
con Object.fromEntries si eso elimina campos repetidos: conservar el serializador
original y verificar que el objeto recibido contiene todos los campos.

Esta integración está pendiente del archivo original; el helper solo no conecta
un formulario desconocido. El cambio deberá compararse con el Index original y
verificarse visualmente antes de publicar una versión.

## Permisos y despliegue

El único scope solicitado por este receptor es `https://www.googleapis.com/auth/drive`,
requerido por Folder.createFile de DriveApp. Ese scope no está limitado a una carpeta;
usar una carpeta dedicada no reduce el alcance OAuth. No se añaden Gmail, Sheets,
lectura de identidad ni URL Fetch. No sustituirlo por drive.file afirmando que
DriveApp lo admite: usar un scope más limitado exigiría otro adaptador/API.
[Referencia oficial de Folder.createFile](https://developers.google.com/apps-script/reference/drive/folder#createFile(BlobSource)).

El manifiesto local configura USER_DEPLOYING y MYSELF como punto inicial privado.
La cuenta ejecutora y el acceso final deben confirmarse en el proyecto. No hacer
pública la Web App por defecto. La UI de despliegue y la política Workspace pueden
restringir las opciones. [Opciones oficiales de ejecución y acceso](https://developers.google.com/apps-script/manifest/web-app-api-executable).

Después de integrar y verificar Index:

1. Incorporar las funciones del receptor al proyecto identificado, preservando
   funciones preexistentes que utilice el frontend y evitando nombres duplicados.
2. Configurar Script Properties y revisar el manifiesto contra los scopes existentes.
   No reemplazar el manifiesto de otro proyecto sin revisar sus dependencias.
3. Autorizar Drive con la cuenta propietaria/ejecutora confirmada.
4. Probar la versión de desarrollo con esa cuenta.
5. En Deploy → Manage deployments, editar el deployment indicado, seleccionar una
   nueva versión y desplegar. Actualizar el deployment existente conserva su URL;
   registrar el número de versión y la cuenta que lo publicó.
6. Probar la URL /exec, no solo /dev, y completar el registro de evidencia.

No colocar tokens, passwords o credenciales en Code.gs, Index o documentación.
El código no registra el payload. Los datos quedan sujetos a los permisos ya
existentes en la carpeta de destino; revisarlos antes de la prueba real.
[Guía oficial de Web Apps](https://developers.google.com/apps-script/guides/web),
[comunicación cliente/servidor](https://developers.google.com/apps-script/guides/html/communication).

## G4.4: Exception Notification Integration

La ruta `?flow=exceptions&workflow_id=<sha256>` es independiente de la revisión
histórica e incremental. Su único propósito es capturar documentación y
aclaraciones de casos ya detectados por Rentify; no admite decisiones de
propiedad, compañía, GL, importación, reserva o exportación.

### Contrato firmado

Antes de enviar el correo, Rentify publica un manifiesto firmado al mismo Web
App mediante `POST` HTTPS. El documento incluye exactamente:

- `workflow_id` y `run_id` (hash del statement de esa ejecución);
- por caso: `exception_id`, `transaction_id`, `exception_type` y
  `evidence_hash`;
- `workflow_manifest_sha256`, timestamp UTC de vigencia corta, nonce, fuente
  emisora, clave de idempotencia y HMAC SHA-256.

El receptor exige `G4_EXCEPTION_PUBLISH_HMAC_SECRET` (mínimo 32 bytes), valida
el HMAC y guarda un archivo inmutable
`g4_exception_workflow_<workflow_id>.json` en la carpeta de submissions. Una
publicación idéntica devuelve `duplicate=true`; contenido distinto para el mismo
workflow se rechaza. No hay fallback a una lista enviada desde el navegador.

`G4_EXCEPTION_PUBLISH_MAX_AGE_SECONDS` es opcional; su valor por defecto es
`300` y sólo permite valores entre `60` y `900`. La firma se compara en tiempo
constante. El nonce debe ser hexadecimal de 32 a 64 caracteres; el timestamp y
el HMAC se validan antes de escribir en Drive.

El formulario carga ese manifiesto ya persistido. Sólo permite una nota por
caso, en el orden del manifiesto. Apps Script reconstruye las identidades,
calcula una `idempotency_key` determinista y crea a lo sumo un receipt:

```text
g4_exception_receipt_<workflow_id>_<idempotency_key>.json
```

El receipt contiene `submission_id`, timestamp UTC, las identidades verificadas,
la fuente, el hash del manifiesto, clave de idempotencia y HMAC con
`G4_EXCEPTION_RECEIPT_HMAC_SECRET` (mínimo 32 bytes). Rentify verifica la firma
y vuelve a comparar cada campo contra el workflow inmutable antes de registrar
la evidencia local. Una respuesta repetida devuelve el mismo receipt; una clave
reutilizada con contenido distinto se rechaza.

### Despliegue pendiente

La implementación local y las pruebas simuladas no despliegan ni envían correo.
Para la prueba controlada hace falta identificar el Script ID y la cuenta
propietaria del despliegue, configurar las dos propiedades secretas mediante un
gestor seguro y publicar una nueva versión del Web App. El comando de intake
exige además estas variables de entorno antes de `--notify-exceptions`:

```text
RENTIFY_G4_EXCEPTION_RECIPIENT
RENTIFY_G4_EXCEPTION_FORM_URL
RENTIFY_REVIEW_SENDER
RENTIFY_G4_EXCEPTION_RECEIVER_URL
RENTIFY_G4_EXCEPTION_PUBLISH_HMAC_SECRET
```

La publicación firmada se confirma antes de enviar el correo. Si el receptor
falla o la confirmación es incierta, no se envía correo y un reintento vuelve a
publicar el mismo manifiesto inmutable. El secreto de receipts se configura en
Apps Script y en el verificador local de Rentify, fuera del código, archivos de
evidencia y SQLite. La importación local de un receipt requiere además
`RENTIFY_G4_EXCEPTION_RECEIPT_HMAC_SECRET`; se realiza de forma explícita con
`g4-intake-exception-receipt` y sólo persiste evidencia de excepción.

## Pruebas y cierre

Desde la raíz del repositorio, con Node.js:

```text
node --test tests/apps_script_receiver.test.cjs
```

32 pruebas simuladas pasan. Cubren doGet, estructura, campos obligatorios, límite
UTF-8, Unicode, fallos de Drive, colisiones de ID, lock ocupado, dos payloads iguales,
ejecuciones aisladas con almacenamiento compartido, nueva ejecución y el transporte.
La simulación de concurrencia no sustituye la prueba de concurrencia de Apps Script.

Para E2E real, registrar primero el estado visual y de consola del Index original.
Enviar tres formularios por /exec: dos idénticos y uno con caracteres especiales.
Para cada uno registrar ID, timestamp, nombre y archivo visible en la carpeta;
abrir el JSON y comparar payload completo contra el objeto enviado. Confirmar tres
archivos, sin sobrescritura, y un solo archivo por recepción confirmada. Probar
también envíos desde dos pestañas. Cerrar y reabrir el navegador; verificar que los
archivos anteriores siguen intactos y un cuarto envío crea evidencia nueva.

Registrar resultados y versión en deployment.json. No marcar COMPLETE hasta que
Index conserve su diseño, el envío real funcione, se verifiquen los JSON en Drive,
el reacceso preserve la evidencia y la cuenta/permisos estén confirmados.

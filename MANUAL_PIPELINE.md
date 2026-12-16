# Ejecución manual AMEX

## Procedimiento mensual

Un statement, un lote y un único bulk final. Se ejecuta desde Git Bash en la carpeta del proyecto.

1. **Insumos.** Descargar el statement (`python scripts/fetch_emails.py` lo trae de accounting@rentify.live) y
   exportar de AppFolio el Vendor Ledger, guardándolo con la fecha en el nombre, sin reemplazar el anterior.
   Rango del export: desde unos 30 días antes del inicio del statement hasta el día del export, con facturas
   pagadas y sin pagar. Un rango que termina con el statement deja fuera lo registrado o pagado después.

   **Regla de registro en AppFolio:** todo cargo de la tarjeta se registra con la fecha del cargo en el
   statement como Invoice Date y Posting Date, aunque se cargue o se pague después. Una factura con otra
   fecha no concilia y además lleva el gasto a otro período.
2. **Conciliar.**
   `python run_pipeline.py --statement "<statement.csv>" --ledger "<vendor_ledger_AAAAMMDD.csv>"`
   Revisar `audit/conciliacion_amex_<inicio>_<fin>.xlsx`: el control de cuadre debe ser cero; los hallazgos
   (importe distinto, otro proveedor) se revisan con data entry. No se genera CSV.
3. **Solicitar a los titulares.**
   `python -m scripts.review.solicitud_amex` crea el Excel con las partidas pendientes.
   `python -m scripts.review.enviar_solicitud_amex --enviar` muestra período, destinatario, partidas por
   titular y total, y pide escribir ENVIAR. Por regla va a Richard, que responde también por Armando.
   Un statement se solicita una sola vez.
4. **Recibir respuestas, en una o varias olas.**
   `python -m scripts.review.recibir_respuesta_amex` descarga lo que llegó; luego el `intake` que muestra.
   Richard puede devolver el mismo Excel varias veces: cada vez entran sólo las filas nuevas o cambiadas.
5. **Revisión contable.**
   `python -m scripts.amex_cardholder_responses review`, después `approve <ID>... --by "<nombre>"` con
   `--gl` cuando falte el GL y `--property` si el destino no es válido; `reject` para descartar.
   La respuesta del titular no es una aprobación.
6. **Reprocesar** con el mismo comando del paso 2, las veces que haga falta. Las partidas aprobadas pasan a
   «Listo para importar»; todavía no se genera CSV.
7. **Cerrar el lote** cuando contabilidad lo da por terminado:
   `python run_pipeline.py --statement "<statement.csv>" --ledger "<vendor ledger>" --bulk-final`
   Genera el único CSV de bulk del statement en `data/clean/`. Después del cierre el statement ya no se
   reprocesa; lo que siga pendiente se resuelve directamente en AppFolio.
8. **Importar en AppFolio** el CSV del paso 7, manualmente. Exportado no es importado: el CSV se conserva
   para recuperarlo, sin volver a crear el gasto.
9. **Verificar.** Exportar de nuevo el Vendor Ledger y comprobar que cada línea del CSV del paso 7 aparece en
   AppFolio (propiedad, proveedor, importe y fecha). Hasta tener esa evidencia, las partidas siguen como
   exportadas, no importadas. Por ahora esta comprobación es manual.

Las partidas pendientes se resuelven con una solicitud en Excel a los titulares, enviada desde
accounting@rentify.live; sus respuestas pasan por revisión contable antes de aplicarse.
Ese ciclo (envío, recepción, revisión y credenciales Gmail) está en [scripts/review/README.md](scripts/review/README.md).

Ejecutar `python run_pipeline.py` o `python main.py`. Ambos usan el flujo AMEX aprobado. Este flujo no procesa Citi.

Statement y Vendor Ledger a procesar: `python run_pipeline.py --statement "<ruta del CSV AMEX>" --ledger "<ruta del Vendor Ledger>"` (también `RENTIFY_STATEMENT` y `RENTIFY_VENDOR_LEDGER`). Sin `--statement`, la carpeta de entrada debe tener un solo CSV; si hay varios, el pipeline se detiene y los lista. Sin `--ledger` se usa `data/raw/appfolio/vendor_ledger.csv`. Conviene guardar cada export del Vendor Ledger con su fecha en el nombre, sin reemplazar el anterior: es la evidencia de la conciliación.

Informe de conciliación: cada ejecución publica `audit/conciliacion_amex_<inicio>_<fin>.xlsx` con resumen por estado (con control de que la suma cuadra con el statement), detalle con la evidencia de AppFolio por partida, totales por titular, contraste con la columna Status cuando el statement la trae y hallazgos. Los hallazgos (mismo importe y fecha con otro proveedor, mismo proveedor y fecha con importe distinto, factura ya usada por otro lote) son sólo para revisión: nunca vinculan ni importan nada.

El CSV vigente se indica en `audit/manual_pipeline_report.json` y se publica en `data/clean/appfolio_batch_<id>.csv`. El informe de propiedades y los proveedores pendientes de creación se publican en `audit/`.

Las decisiones confirmadas por el usuario están en `data/master/confirmed_amex_decisions.v2.json` (antes estaban escritas en `scripts/approved_pipeline.py`). Si cambia sólo el hash de procedencia (mismo contenido, archivo re-guardado), la decisión se re-vincula documentando el cambio en `provenance_history`. Cada decisión se aplica sólo si su `provenance_hash` y sus datos (importe, fecha, comercio, factura) coinciden exactamente; si no, el pipeline se detiene. Para un estado de cuenta nuevo se agregan decisiones a ese archivo, sin tocar el código. Conserve `data/master/confirmed_amex_decisions.json` (v1) como evidencia histórica: contiene la procedencia exacta de las autorizaciones originales. Ninguno de los dos amplía las decisiones a otros cargos.

El estado reside en `%LOCALAPPDATA%/Rentify/financial_pipeline`, fuera de OneDrive; configurable con `RENTIFY_STATE_DIR`. No borre el estado ni cambie su ruta para repetir una carga.

Lotes por statement: con las mismas entradas se reutiliza el lote. Un statement nuevo reemplaza al lote activo: del anterior se conserva en `history/<lote>/` el statement original, las decisiones, el CSV exportado y un manifiesto; en `runs.db` queda el registro de líneas exportadas con su estado de entrega (EXPORTED/IMPORTED) y referencia AppFolio. Sus archivos temporales se borran. Un lote con pendientes no se archiva: queda PENDING con su carpeta completa, y bloquea sólo statements cuyo período se superpone. Reenviar un statement ya archivado no genera de nuevo sus facturas, aunque el archivo se haya vuelto a guardar: las líneas exportadas se controlan por contenido (cuenta, fecha, importe, comercio y ocurrencia), no por el hash del archivo. Las decisiones cuya fecha queda fuera del período del statement se omiten (`NOT_IN_STATEMENT`) y no bloquean. Cambiar decisiones o reglas de un statement ya procesado sigue bloqueado hasta revisar el lote. Exportado no significa importado en AppFolio.

Validación: 98 líneas, USD 3733.82; excluido USD 2854.28; pendiente USD 5018.40. Igualdad de campos comprobada normalizando únicamente la presentación de fechas e importes.

Conciliación contra AppFolio (desde 24-nov-2026): antes de exportar, `scripts/reconciliation/statement_matcher.py` vincula cada transacción con facturas o líneas del Vendor Ledger de forma individual, como parte de una distribución sin referencia o en grupos de compras que suman exactamente una factura. Cada línea de AppFolio se usa una sola vez; lo que admite más de una explicación queda como ambiguo. Una compra y su crédito sin factura se registran como compensación. Ninguna partida pasa al CSV sin coincidencia confirmada: lo que no tiene evidencia queda en revisión (`NO_APPFOLIO_MATCH`) hasta una decisión humana explícita, y una decisión de importar no se aplica si AppFolio ya muestra una factura Amex con el mismo importe, fecha y propiedad. Los CSV generados por el flujo anterior están en `data/clean/_descartados_no_importar/` y no deben importarse.

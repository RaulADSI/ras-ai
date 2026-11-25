# Ejecución manual AMEX

Milestone técnico actual: [G4 — Controlled Financial Resolution & Export](MILESTONE_G4_CONTROLLED_FINANCIAL_RESOLUTION.md).
G4 convierte decisiones humanas en candidatos internos y auditables; no autoriza
AppFolio. El workflow anterior permanece documentado en [Client Review Workflow](MILESTONE_CLIENT_REVIEW.md).
La implementación y configuración están en [scripts/review/README.md](scripts/review/README.md).
La puesta en servicio y entrega real por Gmail siguen pendientes de configuración.

Ejecutar `python run_pipeline.py` o `python main.py`. Ambos usan el flujo AMEX aprobado. Este flujo no procesa Citi.

Statement y Vendor Ledger a procesar: `python run_pipeline.py --statement "<ruta del CSV AMEX>" --ledger "<ruta del Vendor Ledger>"` (también `RENTIFY_STATEMENT` y `RENTIFY_VENDOR_LEDGER`). Sin `--statement`, la carpeta de entrada debe tener un solo CSV; si hay varios, el pipeline se detiene y los lista. Sin `--ledger` se usa `data/raw/appfolio/vendor_ledger.csv`. Conviene guardar cada export del Vendor Ledger con su fecha en el nombre, sin reemplazar el anterior: es la evidencia de la conciliación.

Informe de conciliación: cada ejecución publica `audit/conciliacion_amex_<inicio>_<fin>.xlsx` con resumen por estado (con control de que la suma cuadra con el statement), detalle con la evidencia de AppFolio por partida, totales por titular, contraste con la columna Status cuando el statement la trae y hallazgos. Los hallazgos (mismo importe y fecha con otro proveedor, mismo proveedor y fecha con importe distinto, factura ya usada por otro lote) son sólo para revisión: nunca vinculan ni importan nada.

El CSV vigente se indica en `audit/manual_pipeline_report.json` y se publica en `data/clean/appfolio_batch_<id>.csv`. El informe de propiedades y los proveedores pendientes de creación se publican en `audit/`.

Las decisiones confirmadas por el usuario están en `data/master/confirmed_amex_decisions.v2.json` (antes estaban escritas en `scripts/approved_pipeline.py`). Si cambia sólo el hash de procedencia (mismo contenido, archivo re-guardado), la decisión se re-vincula documentando el cambio en `provenance_history`. Cada decisión se aplica sólo si su `provenance_hash` y sus datos (importe, fecha, comercio, factura) coinciden exactamente; si no, el pipeline se detiene. Para un estado de cuenta nuevo se agregan decisiones a ese archivo, sin tocar el código. Conserve `data/master/confirmed_amex_decisions.json` (v1) como evidencia histórica: contiene la procedencia exacta de las autorizaciones originales. Ninguno de los dos amplía las decisiones a otros cargos.

El estado reside en `%LOCALAPPDATA%/Rentify/financial_pipeline`, fuera de OneDrive; configurable con `RENTIFY_STATE_DIR`. No borre el estado ni cambie su ruta para repetir una carga.

Lotes por statement: con las mismas entradas se reutiliza el lote. Un statement nuevo reemplaza al lote activo: del anterior se conserva en `history/<lote>/` el statement original, las decisiones, el CSV exportado y un manifiesto; en `runs.db` queda el registro de líneas exportadas con su estado de entrega (EXPORTED/IMPORTED) y referencia AppFolio. Sus archivos temporales se borran. Un lote con pendientes no se archiva: queda PENDING con su carpeta completa, y bloquea sólo statements cuyo período se superpone. Reenviar un statement ya archivado no genera de nuevo sus facturas, aunque el archivo se haya vuelto a guardar: las líneas exportadas se controlan por contenido (cuenta, fecha, importe, comercio y ocurrencia), no por el hash del archivo. Las decisiones cuya fecha queda fuera del período del statement se omiten (`NOT_IN_STATEMENT`) y no bloquean. Cambiar decisiones o reglas de un statement ya procesado sigue bloqueado hasta revisar el lote. Exportado no significa importado en AppFolio.

Validación: 98 líneas, USD 3733.82; excluido USD 2854.28; pendiente USD 5018.40. Igualdad de campos comprobada normalizando únicamente la presentación de fechas e importes.

Conciliación contra AppFolio (desde 24-nov-2026): antes de exportar, `scripts/reconciliation/statement_matcher.py` vincula cada transacción con facturas o líneas del Vendor Ledger de forma individual, como parte de una distribución sin referencia o en grupos de compras que suman exactamente una factura. Cada línea de AppFolio se usa una sola vez; lo que admite más de una explicación queda como ambiguo. Una compra y su crédito sin factura se registran como compensación. Ninguna partida pasa al CSV sin coincidencia confirmada: lo que no tiene evidencia queda en revisión (`NO_APPFOLIO_MATCH`) hasta una decisión humana explícita, y una decisión de importar no se aplica si AppFolio ya muestra una factura Amex con el mismo importe, fecha y propiedad. Los CSV generados por el flujo anterior están en `data/clean/_descartados_no_importar/` y no deben importarse.

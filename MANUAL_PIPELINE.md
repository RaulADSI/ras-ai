# Ejecución manual AMEX

Milestone técnico actual: [G4 — Controlled Financial Resolution & Export](MILESTONE_G4_CONTROLLED_FINANCIAL_RESOLUTION.md).
G4 convierte decisiones humanas en candidatos internos y auditables; no autoriza
AppFolio. El workflow anterior permanece documentado en [Client Review Workflow](MILESTONE_CLIENT_REVIEW.md).
La implementación y configuración están en [scripts/review/README.md](scripts/review/README.md).
La puesta en servicio y entrega real por Gmail siguen pendientes de configuración.

Ejecutar `python run_pipeline.py` o `python main.py`. Ambos usan el flujo AMEX aprobado. Este flujo no procesa Citi.

El CSV vigente se indica en `audit/manual_pipeline_report.json` y se publica en `data/clean/appfolio_batch_<id>.csv`. El informe de propiedades y los proveedores pendientes de creación se publican en `audit/`.

Las decisiones confirmadas por el usuario están en `data/master/confirmed_amex_decisions.v2.json` (antes estaban escritas en `scripts/approved_pipeline.py`). Cada decisión se aplica sólo si su `provenance_hash` y sus datos (importe, fecha, comercio, factura) coinciden exactamente; si no, el pipeline se detiene. Para un estado de cuenta nuevo se agregan decisiones a ese archivo, sin tocar el código. Conserve `data/master/confirmed_amex_decisions.json` (v1) como evidencia histórica: contiene la procedencia exacta de las autorizaciones originales. Ninguno de los dos amplía las decisiones a otros cargos.

El estado reside en `%LOCALAPPDATA%/Rentify/financial_pipeline`, fuera de OneDrive; configurable con `RENTIFY_STATE_DIR`. No borre el estado ni cambie su ruta para repetir una carga.

Con las mismas entradas se reutiliza el lote. Entradas modificadas o una ejecución interrumpida requieren revisión/recuperación antes de generar otro lote. La incorporación automática de nuevos períodos a lotes previos no está implementada. Exportado no significa importado en AppFolio.

Validación: 98 líneas, USD 3733.82; excluido USD 2854.28; pendiente USD 5018.40. Igualdad de campos comprobada normalizando únicamente la presentación de fechas e importes.

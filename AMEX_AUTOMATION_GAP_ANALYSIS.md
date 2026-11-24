# AMEX Reconciliation & AppFolio Import Automation — análisis de brechas

**Fecha de análisis:** 12 de noviembre de 2026
**Alcance:** revisión estática del código, migraciones, pruebas y evidencia local.
No se modificaron datos, reglas ni decisiones financieras.

## Resumen ejecutivo

G4 ya implementa gran parte del control técnico: ingesta protegida e idempotente,
clasificación basada en reglas aprobadas, cola de excepciones, decisiones
inmutables, gate financiero basado en evidencia y CSV interno determinista. No se
observa una ruta G4 que importe automáticamente a AppFolio.

Para el MVP de administrador único no se requiere segregación multiusuario ni
autenticación empresarial. La prioridad es separar y evidenciar la materialización
del CSV y la aprobación financiera de su hash exacto. Actualmente `operator`,
`responsible` y `approved_by` se persisten como texto; esto basta como evidencia
inicial, pero el diseño debe conservar una ruta de migración a identidad
autenticada y prohibición de autoaprobación. El modelo de estados del milestone
tampoco está consolidado en una máquina de estados única.

## Matriz de criterios de aceptación

| ID | Estado | Evidencia actual | Brecha / validación pendiente |
| --- | --- | --- | --- |
| AC-01 | IMPLEMENTED | `g4_automated_intake.py` deduplica por procedencia y reutiliza evidencia inmutable; `test_g4_automated_intake.py` cubre reingesta y reintento. | Validar sobre el ledger operativo antes de puesta en producción. |
| AC-02 | REQUIRES_VALIDATION | Las 51 partidas del reporte de septiembre están `UNASSIGNED`; el evaluador de reglas produce `REVIEW_REQUIRED` sin regla aprobada. | Ejecutar la prueba de aceptación completa sobre el extracto de septiembre y conservar evidencia de 51 casos persistidos. |
| AC-03 | IMPLEMENTED | `g4_exception_workflow.py`, `g4_resolution.py` y migraciones 0015/0021–0023 conservan decisiones, evidencia, operador y registros inmutables. | La identidad del operador debe integrarse con autenticación antes de producción. |
| AC-04 | IMPLEMENTED | Reprocesamiento recuperable en `worker.py`; decisiones G4 inmutables y solicitudes de reproceso en migración 0015. | Ejecutar prueba de regresión con decisiones históricas reales en copia de solo prueba. |
| AC-05 | IMPLEMENTED | `g4_financial_gate.py` valida snapshot protegido, centavos, vendor, GL, propiedad, compañía, bloqueos y duplicados; sus resultados son inmutables. | Validar catálogo y fuentes operativas aprobadas. |
| AC-06 | IMPLEMENTED | `g4_internal_export.py` genera bytes deterministas, hash, snapshot y materialización no sobrescribible; `test_g4_internal_export.py` cubre reintento y manipulación. | Definir ubicación productiva protegida y retención. |
| AC-07 | IMPLEMENTED | Los comandos G4 documentan y prueban exportación interna únicamente; el intake y gate prohíben exportar/importar. | Mantener la ausencia de credenciales/ruta de escritura AppFolio en este milestone. |
| AC-08 | PARTIALLY_IMPLEMENTED | `g4-export-internal` exige confirmación explícita, responsable y motivo; los eventos son inmutables. | Separar formalmente la materialización del CSV de la aprobación financiera de su hash exacto. |
| AC-09 | REQUIRES_VALIDATION | Las reglas registran `approved_by` y las exportaciones `responsible`. | Para el MVP, validar evidencia completa del administrador único. Diseñar una migración futura a identidades y bloqueo de autoaprobación. |
| AC-10 | PARTIALLY_IMPLEMENTED | Reintentos de ingesta/evidencia, notificación y exportación están cubiertos; el worker declara recuperación. | Falta una prueba integral de caída/reanudación que abarque ingesta, excepción, resolución, gate y exportación. |

## Cobertura por capa

| Capa | Estado | Componentes |
| --- | --- | --- |
| Ingesta | IMPLEMENTED | `scripts/review/g4_automated_intake.py`, `scripts/ingestion/amex_ledger_adapter.py` |
| Procesamiento con reglas aprobadas | IMPLEMENTED | `g4_accounting_assignment_catalog.py`, migración 0020 |
| Conciliación y matching | IMPLEMENTED | `g4_appfolio_match_report.py`, `g4_company_reconciliation_report.py`, `g4_exception_workflow.py` |
| Excepciones y decisión humana | IMPLEMENTED | `g4_exception_workflow.py`, `g4_resolution.py`, migraciones 0015 y 0021–0023 |
| Gate financiero | IMPLEMENTED | `g4_candidates.py`, `g4_financial_gate.py`, migraciones 0016–0018 |
| Exportación controlada | IMPLEMENTED | `g4_internal_export.py`, migración 0019 |
| Aprobación de administrador único | PARTIALLY_IMPLEMENTED | Hay confirmación, responsable y evidencia inmutable; falta separar la aprobación del hash de la materialización |
| Segregación multiusuario futura | DEFERRED | No es requisito MVP; requerirá identidad autenticada y bloqueo de autoaprobación |
| Modelo único de estados | PARTIALLY_IMPLEMENTED | Estados existen en varias tablas; no hay transición única para el conjunto del milestone |

## Priorización de Fase 2

1. **Aprobación de lote (P0):** separar materialización técnica de aprobación
   financiera y vincular la aprobación del administrador al hash, selección y
   snapshot exactos.
2. **Invalidación de aprobación (P0):** rechazar una autorización si los bytes,
   hash, selección, gate o snapshot cambian después de aprobarse.
3. **Prueba integral de recuperación (P1):** fixture aislado que simule caída y
   reanudación de todo el flujo.
4. **Modelo de estados (P1):** contrato y máquina de transiciones que mapee los
   estados existentes a los definidos en el milestone sin reescribir historia.
5. **Dataset septiembre (P1):** prueba reproducible de las 51 excepciones y sus
   invariantes, sobre una copia aislada del ledger.
6. **SoD multiusuario (futuro):** introducir Google identity, roles y bloqueo de
   autoaprobación cuando se habilite más de un autorizador.

## Límites de seguridad conservados

- No modificar decisiones, clasificaciones o reglas históricas.
- No ejecutar el gate, exportar ni contactar AppFolio como parte de este análisis.
- Ningún cambio propuesto autoriza importación automática en AppFolio.

## Cierre de Fase 1 y riesgos aceptados del MVP

La Fase 1 queda cerrada para el administrador único. `approved_by` es un
administrador **declarado**, no una identidad autenticada: el acceso debe quedar
restringido al usuario Windows autorizado, al ledger SQLite, directorios
operativos y comando de aprobación. Cada aprobación permanece en el registro
inmutable.

Antes de que cualquier milestone futuro consuma una aprobación, debe revalidar
`csv_sha256`, `selection_snapshot_hash` y `materialization_hash`. Una diferencia
bloquea la operación; la evidencia histórica no se borra, pero no puede autorizar
un archivo modificado. La regresión integral sigue pendiente de resultado
concluyente; las 30 pruebas G4 focalizadas son evidencia parcial.

## Siguiente milestone: September 51 Exceptions Validation

La siguiente ejecución debe usar una copia aislada del snapshot AMEX de septiembre
y demostrar: 51 excepciones creadas, cero asignaciones inferidas, cero duplicados,
evidencia para cada decisión humana, cero pendientes exportados, determinismo del
CSV interno y recuperación segura tras una interrupción. No se resolverán casos
ni se exportará ningún CSV real antes de preparar el entorno aislado y la evidencia
de baseline.

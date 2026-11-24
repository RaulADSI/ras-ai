# Milestone — AMEX Reconciliation & AppFolio Import Automation

**Proyecto:** Rentify AI
**Módulo:** conciliación AMEX
**Objetivo:** máxima automatización operativa con controles financieros humanos obligatorios.

## Propósito y principio de control

Automatizar la recepción, normalización, clasificación basada exclusivamente en
reglas aprobadas, conciliación, detección de duplicados y preparación de CSV.
El sistema no puede inferir asignaciones contables faltantes, resolver ambigüedades
financieras ni publicar una importación en AppFolio por sí mismo.

La automatización prepara, valida, reconcilia y documenta. Personal autorizado
decide y aprueba.

## Arquitectura objetivo

1. **Ingesta:** recepción de extractos CSV/API, identificación de cuenta/período,
   verificación SHA-256 e idempotencia.
2. **Procesamiento:** normalización y clasificación de vendor, GL, compañía y
   propiedad sólo mediante reglas contables aprobadas y versionadas. Los casos no
   resueltos pasan a `REVIEW_REQUIRED`.
3. **Conciliación:** comparación con snapshots de AppFolio, prevención de
   duplicados y validación exacta de fecha, importe y moneda.
4. **Excepciones:** cola persistente, resolución humana, evidencia inmutable e
   historial; las decisiones se reprocesan de modo controlado.
5. **Aprobación y exportación:** gate financiero, CSV interno determinista,
   aprobación humana del lote y autorización separada para cualquier importación
   posterior en AppFolio.

## Controles transversales

- Repetir un extracto no crea transacciones, decisiones, excepciones ni lotes
  duplicados. Una interrupción debe poder recuperarse de forma segura.
- Las decisiones y reglas históricas no se sobrescriben: su corrección requiere
  una acción posterior, trazable y auditable.
- Para el MVP de un único administrador, la aprobación financiera es una
  confirmación explícita y separada de la materialización del CSV. Conserva
  usuario declarado, fecha, acción, evidencia, versión de reglas, lote, hash y
  transición de estado. El diseño debe permitir añadir una prohibición de
  autoaprobación cuando haya más de un usuario autorizado.

## Dataset de aceptación: septiembre 2026

Las 51 transacciones AMEX sin compañía asignada son el conjunto de aceptación
obligatorio. Deben ser ingeridas y quedar en `REVIEW_REQUIRED`, sin inferir
compañía ni propiedad. Una decisión humana autorizada debe conservar evidencia y
autor, y el reprocesamiento sólo debe aplicar decisiones aprobadas sin duplicar
registros. Lo no resuelto no puede ser exportado.

## Criterios de aceptación

| ID | Requisito | Resultado esperado |
| --- | --- | --- |
| AC-01 | Ingesta repetida | Resultado idéntico, sin duplicados |
| AC-02 | 51 casos sin compañía | 51 excepciones; cero asignaciones inferidas |
| AC-03 | Resolución humana | Trazabilidad completa |
| AC-04 | Reprocesamiento | Preserva decisiones aprobadas |
| AC-05 | Gate financiero | Discrepancias bloquean el flujo |
| AC-06 | CSV interno | Determinista y reproducible |
| AC-07 | AppFolio | Sin publicación automática |
| AC-08 | Aprobación de lote | Autorizada y trazable |
| AC-09 | Aprobación única controlada | Evidencia explícita; preparada para SoD futura |
| AC-10 | Recuperación | Reanuda sin efectos duplicados |

## Gate financiero y estados

Antes de preparar una exportación se validan fecha, importe exacto, moneda,
vendor, GL, compañía, propiedad, duplicidad, autorización de regla y conservación
de valores originales y centavos. Cualquier dato faltante, ambiguo o contradictorio
bloquea la exportación.

El diseño operativo debe distinguir como mínimo `INGESTED`, `PROCESSING`,
`REVIEW_REQUIRED`, `RECONCILED`, `READY_FOR_APPROVAL`, `APPROVED`,
`READY_FOR_EXPORT`, `EXPORTED`, `REQUIRES_RECONCILIATION` y `REJECTED`. La
autorización y confirmación de importación AppFolio son flujos separados de la
aprobación del CSV interno.

## Perfil MVP: administrador único

El MVP no requiere administración de múltiples usuarios ni infraestructura de
identidad empresarial. Un único administrador puede mantener reglas, revisar
excepciones y aprobar el lote, siempre que el sistema conserve evidencia
inmutable de cada acción. La generación del CSV y la aprobación del hash exacto
son eventos distintos; cualquier modificación invalida la aprobación. La
importación AppFolio sigue siendo manual e independiente. La futura incorporación
de un segundo aprobador debe poder imponer segregación de funciones sin rediseñar
la evidencia histórica.

## No objetivos

Este milestone no autoriza inferencia automática de compañías/propiedades,
exclusión automática de ambigüedades, modificación silenciosa de decisiones
históricas, ni importación automática en AppFolio.

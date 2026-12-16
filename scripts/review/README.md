# Solicitudes a titulares AMEX: envío, recepción y revisión

Las partidas que el pipeline deja pendientes (sin factura en AppFolio o sin propiedad) se piden a los
titulares con un Excel; sus respuestas se registran como propuestas y sólo se aplican después de la
revisión contable. Nada de este ciclo importa en AppFolio.

## Credenciales Gmail

Fuera de OneDrive y del repositorio, en `%LOCALAPPDATA%\Rentify\secrets\`:

- `client_secret.json`: cliente OAuth de tipo app de escritorio.
- `review-gmail-send-token.json`: sólo envío, autorizado con accounting@rentify.live.
- `review-gmail-read-token.json`: sólo lectura del buzón de accounting; lo usan `scripts/fetch_emails.py`
  (statements) y `recibir_respuesta_amex.py` (respuestas).

Autorizar el envío (abre el navegador; entrar con accounting@rentify.live):

```
python -m scripts.review gmail-authorize --credentials "$LOCALAPPDATA/Rentify/secrets/client_secret.json" --token "$LOCALAPPDATA/Rentify/secrets/review-gmail-send-token.json"
```

El token de lectura se crea la primera vez que corre `python scripts/fetch_emails.py`.

## Ciclo

1. **Solicitud**, después de correr el pipeline con `--statement`:
   ```
   python -m scripts.review.solicitud_amex
   ```
   Toma la última corrida publicada (`audit/manual_pipeline_report.json`), agrupa por titular las partidas en
   revisión y crea `audit/solicitudes/<inicio>_<fin>/` con `amex_pending_charges_<inicio>_<fin>.xlsx` y el
   listado congelado. El menú sale de `data/master/property_menu.json` (editable; cada destino se valida
   contra el directorio de AppFolio; `split_group` reparte en partes iguales). Por regla va a
   ricky@rentify.live (`--para` para otro). Un statement ya solicitado no se regenera.
2. **Envío** desde accounting@rentify.live (`enviar_solicitud_amex.py`):
   - `--prueba` envía sólo a accounting; `--verificar-prueba --remitente ... --responder-a ...` registra lo
     observado. La prueba verificada vale para los envíos siguientes.
   - `--enviar [--solicitud <carpeta>] [--nota "..."]` envía la última solicitud generada; comprueba la
     huella del Excel y no repite un statement ya solicitado.
   - El registro único `audit/solicitudes/envios.json` guarda destinatario, período, IDs y huellas. Un
     resultado incierto bloquea el reintento hasta revisar el buzón.
3. **Recepción**: `python -m scripts.review.recibir_respuesta_amex [--solicitud <carpeta>]` descarga del hilo
   los adjuntos CSV/Excel de otros remitentes a `<carpeta>/respuestas/`, sin sobrescribir, y muestra el
   comando de intake.
4. **Intake, revisión y aprobación** (`python -m scripts.amex_cardholder_responses`):
   - `intake`: cada fila válida queda como CLASSIFY `PROPOSED`, con la respuesta como evidencia.
   - `review`: lista lo propuesto y si el destino es válido en el directorio de AppFolio.
   - `approve --by ... [--gl ...] [--property ...]`: exige GL y destino válido; `reject` descarta.
5. **Reproceso**: `python run_pipeline.py --statement ...` aplica sólo las decisiones aprobadas y no genera CSV.
   El cierre del lote, `--bulk-final`, genera el único bulk del statement; después ya no se reprocesa.

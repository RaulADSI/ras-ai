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

1. **Solicitud.** Excel con las partidas pendientes de cada titular y menú desplegable de propiedades
   (incluye opciones "ALL BUILDINGS" que reparten en partes iguales). El listado congelado de la solicitud
   (`listado_solicitudes.json`) conserva transacciones, opciones del menú y su destino AppFolio.
2. **Envío** desde accounting@rentify.live (`enviar_solicitud_amex.py`):
   - `--prueba` envía sólo a accounting; `--verificar-prueba --remitente ... --responder-a ...` registra lo
     observado; `--enviar` exige la prueba verificada y comprueba la huella de los adjuntos.
   - El registro `envios_programaticos.json` guarda destinatario, IDs y huellas. Un resultado incierto
     bloquea el reintento hasta revisar el buzón; una solicitud enviada no se repite.
3. **Recepción** (`recibir_respuesta_amex.py`): descarga del hilo los adjuntos CSV/Excel de otros remitentes,
   sin sobrescribir, y muestra el comando de intake.
4. **Intake, revisión y aprobación** (`python -m scripts.amex_cardholder_responses`):
   - `intake`: cada fila válida queda como CLASSIFY `PROPOSED`, con la respuesta como evidencia.
   - `review`: lista lo propuesto y si el destino es válido en el directorio de AppFolio.
   - `approve --by ... [--gl ...] [--property ...]`: exige GL y destino válido; `reject` descarta.
5. **Reproceso**: `python run_pipeline.py --statement ...`. Sólo las decisiones aprobadas se aplican; un
   statement ya exportado no se reprocesa con decisiones nuevas.

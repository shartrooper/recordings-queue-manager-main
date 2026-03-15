# Recordings Queue Manager

Queue-backed Go service that waits for dialer recordings to become available, resolves the final URL, and pushes the updated lead payload to an external callback.

## High-Level Workflow

1. **Ingress** – External systems `POST /v1/jobs` with an arbitrary JSON payload that includes a `recording_url` path (usually just the file path produced by the dialer).
2. **Enqueue** – The service stores the payload in an in-memory job queue and immediately returns `202 Accepted` to the caller.
3. **Verification loop** – Background workers rotate through the configured dialer hosts, appending the recording path and checking for `200 OK` (HEAD first, then a ranged GET if needed). Each host is tried at most once per minute; the job expires after 15 minutes.
4. **Completion** – On success, the worker records the fully-qualified URL (`https://domain/path`) and invokes the downstream callback with the original payload plus the resolved `recording_url`. If the recording never comes online within the deadline, the same callback is triggered with `recording_url` set to an empty string.

## Repository Layout

- `cmd/queue-manager` – Service entrypoint.
- `config/dialers.yaml` – Inventory of dialer domains and IPs used during rotation.
- `internal/app` – Wiring for configuration, HTTP transport, queue, and workers.
- `internal/queue` – In-memory scheduler enforcing cadence and deadlines.
- `internal/worker` – HTTP verifier that probes dialer hosts.
- `internal/callback` – Downstream callback client.
- `internal/transport/http` – Ingress handlers.

## Configuration

Environment variables (defaults in parentheses):

| Variable | Description |
| --- | --- |
| `HTTP_ADDR` (`:7080`) | Listen address for the ingress API. |
| `WORKER_COUNT` (`4`) | Number of concurrent verifier workers. |
| `REQUEST_TIMEOUT` (`2s`) | Per-attempt HTTP timeout when probing dialers. |
| `CALLBACK_URL` (required) | Downstream endpoint to receive the updated payload. |
| `CALLBACK_TIMEOUT` (`5s`) | Timeout for the callback request. |
| `ATTEMPT_INTERVAL` (`1m`) | Minimum spacing between dialer host attempts for a job. |
| `MAX_ATTEMPT_WINDOW` (`15m`) | Cutoff for abandoning a job. |
| `DIALER_CONFIG_PATH` (`config/dialers.yaml`) | Path to the dialer inventory file. |
| `ALLOW_INSECURE_TLS` (`false`) | Set to `true` to skip TLS verification (use only for testing). |
| `SHUTDOWN_GRACE` (`15s`) | Grace period for HTTP shutdown. |

Update `config/dialers.yaml` to change rotation order or host details. Each entry must supply an `ip` and `domain`.

## Running Locally

Prerequisites:
- Go 1.22 or newer

Steps:

```bash
# Install dependencies (handled automatically by go build/test)
go mod tidy

# Run the service
CALLBACK_URL="https://example.com/recordings" go run ./cmd/queue-manager
```

The server listens on `http://localhost:7080` by default.

`.env` files are loaded automatically (via `godotenv`) when present, so you can keep local settings like `CALLBACK_URL` and `HTTP_ADDR` there.

## API

### `POST /v1/jobs`

Accepts any JSON document that includes a string field `recording_url`. The handler queues the job and responds immediately:

```bash
curl -X POST http://localhost:7080/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
        "channel": "C08QRV7RMT4",
        "name": "Rebek Winn 2!",
        "recording_url": "/RECORDINGS/MP3/20250806-133457_4692600186_153_METALMA-all.mp3"
      }'
```

Response:

```
HTTP/1.1 202 Accepted
```

No body is returned.

## Callback Contract

When a job completes, the service POSTs the original payload plus an updated `recording_url` to `CALLBACK_URL`. Examples:

- **Success:** `recording_url` becomes an absolute HTTPS URL (e.g., `https://sip9.external.theccdocs.com/recordings/...`).
- **Timeout/Failure:** `recording_url` is set to an empty string.

The callback must return any 2xx status; other responses are logged as errors and not retried.

## Testing

```bash
go test ./...
```

Unit tests cover the queue scheduler, dialer rotation, HTTP verification fallbacks, and callback delivery logic.

## Operational Notes

- The in-memory queue is intentionally simple. If persistence across restarts is required, introduce an external store (Redis/RabbitMQ) and adapt the queue manager accordingly.
- Monitor logs for messages like `job <id> deadline reached` to identify dialer failures or long-running jobs.
- Set `ALLOW_INSECURE_TLS=true` only in controlled environments where dialers use self-signed certificates.

## License

Distributed under the [MIT License](LICENSE).#+#+#+#+#+#+#+#+#+#+#+#+#+#+*** End Patch
# subject-broker

Assigns XNAT subject labels so that a patient's PatientIDs share one subject. An XNAT
plugin calls `POST /v1/subject-label` with a PatientID and gets its label back.

The API is described in `openapi.json`, which the service also serves at
`/openapi.json`. The chart is in `chart/`.
[ADR 0001](docs/adr/0001-subject-labels-from-a-broker.md) describes how the broker
assigns labels and why, and [ADR 0002](docs/adr/0002-batched-lake-lookups.md) why it
batches lake lookups.

## Configuration

Environment variables, prefixed `SUBJECT_BROKER_`:

| Variable | Default | Purpose |
|---|---|---|
| `API_TOKEN` | required | Bearer token callers present |
| `DATABASE_URL` | required | PostgreSQL connection |
| `DATABASE_TIMEOUT` | `10` | Seconds to wait for a PostgreSQL connection |
| `LABEL_PREFIX` | `M` | Letters and digits before the label's 8 digits |
| `PORT` | `8080` | Port the API listens on |
| `TRINO_HOST`, `TRINO_PORT`, `TRINO_CA_CERT` | `trino`, `8443`, system CAs | Trino, over HTTPS |
| `TRINO_AUTH_TOKEN_URL`, `TRINO_AUTH_CLIENT_ID`, `TRINO_AUTH_CLIENT_SECRET` | none | Client credentials for the broker's principal |
| `TRINO_AUTH_TIMEOUT` | `15` | Seconds to wait for the principal's Keycloak token |
| `RESOLVER` | `trino` | `fixture` to read linked IDs from a file instead of the lake |
| `FIXTURE_PATH` | `/app/fixture/patients.json` | The fixture file |
| `LOOKUP_TIMEOUT` | `20` | Seconds a request waits for the lake, its wait for a query included, before it gets 503 |
| `LOOKUP_CONCURRENCY` | `4` | Lake queries running at once |
| `LOOKUP_BATCH_DELAY` | `0.25` | Seconds a PatientID waits for others to share its query, while another query runs |
| `LOOKUP_BATCH_SIZE` | `200` | Most PatientIDs in one query |
| `LOOKUP_QUEUE_SIZE` | `1000` | PatientIDs that may wait for a query; more get 503 |

The broker applies its database migrations at startup and exits if they fail.

## Fixture mode

With `RESOLVER=fixture` the broker needs no lake, and logs a warning at startup saying so.
The fixture file lists the IDs of each patient, and is re-read on every lookup:

```json
{"patients": [["1234567", "123456789"], ["7654321"]], "unavailable": false}
```

Set `"unavailable": true` to make lookups fail as they would with the lake down.

```bash
docker network create broker
docker run -d --network broker --name broker-db -e POSTGRES_PASSWORD=pw postgres:18
docker run -d --network broker -p 8080:8080 --restart on-failure \
  -e SUBJECT_BROKER_API_TOKEN=dev-token \
  -e SUBJECT_BROKER_DATABASE_URL=postgresql://postgres:pw@broker-db:5432/postgres \
  -e SUBJECT_BROKER_RESOLVER=fixture \
  -v "$PWD/patients.json:/app/fixture/patients.json:ro" \
  ghcr.io/washu-tag/subject-broker:<version>
curl -H 'Authorization: Bearer dev-token' -H 'Content-Type: application/json' \
  -d '{"patientId": "1234567"}' http://localhost:8080/v1/subject-label
```

## Tests

```bash
uv sync
SUBJECT_BROKER_TEST_DATABASE_URL=postgresql://postgres:test@localhost:5432/subject_broker_test uv run pytest
```

Tests that need PostgreSQL are skipped when the variable isn't set.

## Releases

Every commit on `main` publishes the image, `ghcr.io/washu-tag/subject-broker`, and the
chart, `oci://ghcr.io/washu-tag/charts/subject-broker`, under one version:
`0.<commit date>.<commit count>`. A published version is never pushed again. The count
needs `main`'s history to stay linear, so `main` takes squash merges and no force pushes.

Sites install a chart version (`chart/README.md`), which runs the image of the same
version.

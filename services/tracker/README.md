# Tracker service

The public FastAPI service called by the CLI and SDK keeps run and task state in PostgreSQL, schedules tasks onto sandboxes, and stores benchmark artifacts.

- A separately deployed Control API owns database access for executors on the same PostgreSQL database.
- Its task-read response includes the persisted starter email for grading attribution.
- Each dispatch starts one business executor under a minimal independent deadline watchdog.
- The executor entrypoint owns SIGTERM coordination and joins dispatch-owned work before closing its event loop; the watchdog remains the hard-kill fallback.
- The executor uses authenticated typed business HTTP operations and its invocation key; neither process connects to PostgreSQL.

## Schema changes

Executors never connect to PostgreSQL, so migrations deploy on the ordinary push path without stopping runs.

- A migration that declares `requires_maintenance = True` makes the push maintenance-required. CI waits for approval, stops runs, migrates, deploys, then reopens admission.

- First adoption of DB-independent executors stopped all runs and the old SQL-dependent executor cohort once.
- Drop a table or column only after the code that reads it has shipped.

Ordinary deployments retain the existing public HTTPS entrypoint with a private backend.
The release-test driver retains its existing private HTTP connection.

## Run it locally

From `services/tracker`:

```bash
make install

# Build and start PostgreSQL, the explicit migration, control, and Tracker API with Docker Compose,
# then tail the logs
make tracker-service
```

- The public API serves at `http://localhost:8000`.
  - Point the CLI at it with `export VALKYRIE_URL=http://localhost:8000`.
  - The separate control service listens on `127.0.0.1:8002` for executors, not CLI traffic.
- Docker Compose reads AWS credentials and `EXECUTOR_BOOTSTRAP_KEY` from your shell.
  - Its local-only payload key is shared by the API and control containers; do not use this fixed key in a deployed stage.
  - Remote grading requires a dedicated `REMOTE_GRADER_KMS_KEY_ID`, AWS credentials,
    a configured region, and a chosen nonempty `VALKYRIE_STAGE` issuer; Compose uses
    `AWS_REGION`, while host processes can use `AWS_DEFAULT_REGION` or an AWS profile.
  - Set matching Tracker API and grading-service worker keys for each enabled service:
    `vcb` uses `VCB_REMOTE_GRADER_WORKER_API_KEY`, `vcb-1-100` uses
    `VCB100_REMOTE_GRADER_WORKER_API_KEY`, and `cyber-range` uses
    `CYBER_REMOTE_GRADER_WORKER_API_KEY`; configure the service's issuer-to-Tracker
    URL and worker-key maps for that same issuer.
  - `VALKYRIE_STAGE` also applies existing local API policies: `bench` restricts
    `vals.ai` secret changes to admins, and enabled project Gateway key requests
    use the stage as their environment.
  - Runs still need a benchmark service and AWS access.
  - To run benchmarks without AWS, use `make local-tracker`; see [Run Tracker locally](https://docs.valkyrie.vals.ai/self-hosting/local-tracker).
- Rebuild the image to run changed code. Every dispatch, including a retry or resume, runs
  the code in the current image.

```bash
# Build the image
make build

# Start PostgreSQL, the explicit migration task, control, and Tracker API
make run

# Tail the Tracker logs
make logs

# Stop the stack
make stop

# Stop the stack and remove its images
make clean
```

`MODEL_GATEWAY_PROJECT_KEYS_MODE` controls project Gateway keys for organizations
using managed secrets.

- Hosted DEV, BENCH, and PROD deploy with `automatic` mode. Their protected GitHub
  Environments each supply `MODEL_GATEWAY_URL` and an account-local
  `MODEL_GATEWAY_MACHINE_API_KEY_SECRET_NAME`.
- The three stages share the connected DEV Gateway URL, but each stage loads its
  registered machine bearer from a secret in its own AWS account.
- Release-test and file-backed local Tracker use supplied keys.
- For a standalone Tracker with no mode set, the process defaults to `manual`.

| Mode | New projects | New runs selecting a project |
| --- | --- | --- |
| `manual` | No Gateway request | Use supplied keys |
| `provision` | Request a Gateway key and save its request ID | Use supplied keys |
| `automatic` | Request a Gateway key and save its request ID | Collect an approved key and select its secret references; a missing or unapproved binding blocks the run, with no supplied-key fallback |

- Hosted Dev, Bench, Prod, and Smith file new key requests with Projects instead of Gateway.
- A key request that fails at create leaves the project saved with no key, as the Gateway path does. A member files it
  again at `POST /projects/by-id/{project_id}/key-requests`, and the project service returns the same request.
- Platform admins list and decide those requests at `GET /key-requests` and
  `POST /projects/by-id/{project_id}/key-requests/{request_id}/{decision}`.
- A member of the project's org or a platform admin requests a personal key at `POST /projects/by-id/{project_id}/personal-keys`.
  The personal-key login owns the key and can collect, rotate, or revoke it under `.../personal-keys/{key_id}/`.
- Tracker refreshes owners in hosted Dev, Bench, and Prod. Before deploying, verify `DESCOPE_EXPECTED_ISSUER`, `DESCOPE_ORGANIZATION_ID` and every stored owner.
- `PERSONAL_KEY_OWNER_SWEEP=false` turns the owner refresh off. Smith sets it because it cannot look up staff owners.
- For a separate owner directory, give Tracker that directory's `PERSONAL_KEY_MANAGEMENT_KEY`.
  - Use the native bearer for project access.
  - Send the owner session in `valkyrie_personal_owner` on key lists and personal actions.
  - Key lists retain native admin controls without owner proof.
- Tracker checks the original issuer and subject, enabled status and company tenant. Confirmed deletion, disablement or departure suspends that issuer's keys.
- A successful check restores eligible keys.
- A lookup error or identity mismatch preserves the last decision. Tracker logs failures and retries after the next interval.
- Only the worker holding the sweep's Postgres advisory lock runs it, so each owner is checked once per interval.
- A whole sweep pass that fails, such as when Postgres cannot be reached, logs `personal_key_sweep_failed` and counts the `valkyrie.personal_key_sweep.pass_failed` Sentry metric. The next pass runs on schedule.
- Only platform admins list, read and register the services that may own Gateway keys, at `GET /gateway-services`, `GET /gateway-services/{service_id}` and `POST /gateway-services` (201). Anyone else gets 403.
  - Blank names get 422. Different service IDs may share a name.
- A platform admin requests a service key at `POST /projects/by-id/{project_id}/service-keys`.
  Collect or rotate it at the corresponding key route.
- A personal or service key can start with a daily, weekly, or monthly cap, including zero.
  Manage the cap afterward at `/projects/by-id/{project_id}/key-limits`.
- For a standalone AWS-backed Tracker explicitly using `provision` or `automatic`, set
  `MODEL_GATEWAY_URL` and `MODEL_GATEWAY_MACHINE_API_KEY` in the Tracker process.
- Tracker reads them when requesting or collecting a key, not at startup.
- Hosted deployments instead inject the account-local machine bearer from the Secrets
  Manager secret named by their GitHub Environment.
- Runner tasks do not receive that bearer or the Gateway endpoint.
- The machine API key is not the executor's project key or the release-test gateway
  control token.

Backfill a Gateway key request for every existing project in the relevant hosted
stage and obtain its approval before deploying that stage's Tracker.

- Projectless runs continue to use supplied keys.
- A file-only local Tracker also uses supplied keys.
- An AWS-backed local Tracker can explicitly select a non-manual mode only with a Gateway
  configured for its own project database and organization. A DEV Gateway URL alone does
  not establish that trust.
- On retry or resume, a run started on a project Gateway key switches to the key of the
  project it was last retagged into. A run without one keeps its saved `MODEL_GATEWAY_URL`
  and `MODEL_GATEWAY_API_KEY` references, or their absence.
- It doesn't accept overrides for those keys. Other secret overrides still work.

## Dataset archive worker

Hosted uploads run in Lambda after the API saves the queued job. Local deployments use the archive worker.

- The console submits archives through the [upload API](src/tracker/api/dataset_uploads.py). Publication starts only after the caller reviews and confirms the validated digest.
- Each job uses its owning organization's storage and the recorded archive checksum.
- The API invokes `DATASET_UPLOAD_FUNCTION` directly for validation and publication. Duplicate events cannot claim an active or completed job.
- Each Lambda invocation has a 15-minute runtime limit. Each phase retains a 30-minute deadline and permits at most three processing attempts.
- A scheduled invocation runs every minute to expire jobs, clean temporary archives, and redispatch missed events or abandoned claims.
- Validation stores up to 16 task archives concurrently. It releases the downloaded ZIP after extraction and each extracted task after packing.
- Uploads accept ZIP files up to 4 GiB, expanded content up to 5 GiB, and at most 100,000 entries.
- The local worker uses database notifications and a 30-second recovery check. Its child processes enforce each phase's deadline, and cleanup runs every five seconds.
- Upload status streams send committed changes to the browser. Clients reconnect from the saved status after a connection failure.
- After validation or cancellation, cleanup removes the temporary archive. Failed cleanup becomes eligible again after one minute.
- Temporary archives use `dataset-uploads/`. Published task archives remain under `datasets/`.

Start `make local-tracker` first. In another terminal at `services/tracker`, run:

```bash
make dataset-worker
```

- Both targets share default configuration and database values. If you override `CONFIG` or `LOCAL_DATABASE_URL`, use the same values for both targets.
- File-backed storage does not issue browser upload forms. The [local publication test](tests/integration/local/database/test_dataset_uploads.py) stages archive bytes, queues validation, and reopens the published version.
- The [infrastructure definition](../../infra/dataset_upload_worker.py) creates a Lambda per stage with 4 GiB memory, 10 GiB temporary storage, and four concurrent invocations.
- Lambda reads its database credentials from Secrets Manager and assumes storage access for the job's organization. It receives no provider, Gateway, or grading secrets.
- The infrastructure and tenant bucket definitions set expiry to two days for temporary archives and one day for noncurrent versions. S3 schedules deletion asynchronously.
- The shared bucket definition permits browser uploads from `https://dashboards.vals.ai` and the stage's Valkyrie Platform address. New tenant buckets use the comma-separated `DATASET_UPLOAD_ORIGINS` environment variable for permitted origins.
- Before browser uploads, follow [existing tenant bucket updates](../../internal/tracker-operations.md#existing-tenant-upload-storage). Bucket creation leaves recorded tenant buckets unchanged.
- Lifecycle cleanup covers uploads that finish after job cleanup. A previously issued S3 form can remain usable after cancellation.

For the credential-free archive-to-publication test, run this command from `services/tracker`. The test uses its own database and covers the local worker and Lambda handler with local event delivery.

```bash
uv run pytest tests/integration/local/database/test_dataset_uploads.py::TestDatasetUploads::test_archive_to_published_version -q
```

## Tests

```bash
# Unit and local integration tests
make test

# Unit tests and Alembic migrations
make test-unit

# Alembic migration tests only
make test-alembic

# Local API and PostgreSQL tests
make test-integration-local

# AWS, benchmark service and sandbox tests
make test-integration-live
```

Tracker PR CI runs two required static partitions in parallel on 8-vCPU runners: unit tests and local integration (including all eight watchdog cases), each with six workers.

- The broad Tracker-related trigger remains in place.
- The `tracker-tests` aggregate combines both PR coverage artifacts and requires 85% coverage.
- Local `make test` still runs the entire unit and local integration suite.

The Docker-backed continuity tests build their own MinIO image from a checksum-pinned
official release package in `tests/integration/local/minio/Dockerfile`. They need Docker
and network access to fetch the Alpine base image and native x86-64 or ARM64 package;
no Go compilation or prebuilt MinIO registry image is required.

The Docker runtime check needs a Docker daemon. Use your Docker context's socket when it
differs:

```bash
DOCKER_HOST=unix:///var/run/docker.sock uv run pytest tests/integration/docker
```

`tests/integration/live` uses the AWS SDK default credential chain, including an AWS SSO
profile, and reads these settings from the shell or `services/tracker/.env`:

```env
# Region for Secrets Manager, S3 and CloudWatch
AWS_DEFAULT_REGION=us-east-1

# S3 bucket for agent artifacts
TEST_AWS_S3_BUCKET=

# CloudWatch log group
TEST_LOG_GROUP=

# Secrets Manager secret holding the Daytona provider settings
TEST_DAYTONA_SECRET_NAME=

# Domain of the benchmark service
BENCHMARK_SERVICE_BASE_URL=

# Cloud Map namespace used when no base URL is set
BENCHMARK_SERVICE_CLOUDMAP_NAMESPACE=local

# Access key for the benchmark service
BENCHMARK_SERVICE_AUTH_KEY=
```

## Migrations

See [Database and migrations](src/tracker/database/README.md).

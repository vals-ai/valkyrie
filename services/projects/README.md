# Project service

The project service will own each project, its limit, its key secret and its total cost. Today it is the only store of Tracker's project rows.

- `GET /health` returns `{"status": "ok"}` when the service can query its Postgres database at `DATABASE_URL`, and 503 otherwise.
- `GET /orgs/{org_id}/projects` lists an org's projects in Tracker's `GET /projects` body, and the per-project routes create, read, save, archive, unarchive and delete one project and set its Gateway IDs. Every project route needs `Authorization: Bearer $PROJECT_SERVICE_TOKEN`.
- `GET /projects` lists every project in every org, archived and deleted ones included, for Tracker's analytics feed.
- `PUT /orgs/{org_id}/projects/{project_id}/limit` with `{"limit_dollars": "80", "reason": "full rerun"}` saves a project's limit and its optional reason in `project_limit`, and each save raises the row's `version` by one.
- `GET` on the same path returns the limit, null when none is set, with `applied` true once the Gateway has confirmed it.
- `POST /orgs/{org_id}/projects/{project_id}/limit-requests` with `{"limit_dollars": "120", "reason": "full rerun"}` files a pending raise in `project_limit_request`, and `GET` on the same path lists a project's raises, newest first.
- `GET /limit-requests?status=pending` lists every org's raises on live projects, newest first, each with its `org_id`; Tracker serves it to platform admins.
- `POST .../limit-requests/{request_id}/approve` saves the raise's limit as `PUT .../limit` does, and `.../deny` closes it without one. Tracker checks who may decide; this service trusts its token.
- The service then pushes each limit the Gateway has not confirmed (`gateway_confirmed_limit`) to the Gateway's `PUT /admin/managed-auth/machine/projects/{id}/budget` with its `version` and reason, at once and then every 30 seconds until the Gateway accepts it. It uses `MODEL_GATEWAY_URL`, `MODEL_GATEWAY_MACHINE_API_KEY` and `VALKYRIE_STAGE`.
- Archive and unarchive also call the Gateway's `POST /admin/managed-auth/machine/projects/{id}/archive` or `/unarchive` when the project has a `gateway_key_id`, and return 503 when the Gateway fails.
- A retry sends the same version, and the Gateway ignores a version older than the one it applied, so a late push cannot overwrite a newer limit.
- Projects runs the spend sweep every five minutes only when all of these settings are present. Otherwise Gateway keeps enforcing existing flags, and the cap outbox keeps running.
  - Gateway: `MODEL_GATEWAY_URL` and `MODEL_GATEWAY_PROJECT_AUTH_KEY`.
  - Usage API: `USAGE_API_URL` and `GATEWAY_STAGE`.
- `GET /orgs/{org_id}/projects/{project_id}/cost?environment=` returns all-time Tracker run costs and model costs through `through`.
- Projects reads project and sweep spend from the Usage API Function URL with AWS SigV4 when `USAGE_API_URL` is configured, and keeps the existing Tracker plus Gateway run-sums path on bench and prod until their Usage API URL is set.
- The Usage API path returns HTTP 503 when the Usage API, its export watermark, or AWS credentials are unavailable, and HTTP 409 when `environment` does not match `VALKYRIE_STAGE`.
- `GET /orgs/{org_id}/projects/{project_id}/budget?environment=` returns `limit_usd` from `project_limit`, `spend_usd` as the cost route's `total_usd`, and `remaining_usd` floored at 0. `limit_usd` and `remaining_usd` are null when no limit is saved.
- Key spend counts when its run is not linked to any project. The body includes `tracker_by_type_usd`, `run_model_usd`, `key_model_usd` and `grading_model_usd` beside `total_usd`.
- `PUT /orgs/{org_id}/raw-key-links` takes `provider`, `account`, `key_id`, and `project_handle`. It replaces the earlier link with the named live project in that org.
- `GET` on the same path lists the org's links with each project's handle, and `DELETE` with the key as query parameters removes one.
- Alembic owns the schema: `alembic upgrade head` creates or updates it before the service starts.
- Run it with its own database: `docker compose up --build`, then open http://localhost:8010/health.
- Test it: `uv run pytest`.

# Project service

The project service will own each project, its limit, its key secret and its total cost. Today it is the only store of Tracker's project rows.

- `GET /health` returns `{"status": "ok"}` when the service can query its Postgres database at `DATABASE_URL`, and 503 otherwise.
- `GET /orgs/{org_id}/projects` lists an org's projects in Tracker's `GET /projects` body, and the per-project routes create, read, save, archive, unarchive and delete one project and set its Gateway IDs. Every project route needs `Authorization: Bearer $PROJECT_SERVICE_TOKEN`.
- `GET /projects` lists every project in every org, archived and deleted ones included, for Tracker's analytics feed.
  - `?include_spend=true` adds `spend_usd` from the Usage API for nondeleted projects with positive limits.
  - If a total is missing, only that project's `spend_usd` is omitted; missing spend does not count as zero.
- `PUT /orgs/{org_id}/projects/{project_id}/limit` with `{"limit_dollars": "80", "reason": "full rerun"}` saves a project's limit and its optional reason in `project_limit`, and each save raises the row's `version` by one.
- `GET` on the same path returns the limit, null when none is set.
  `applied` reports legacy Gateway confirmation of the dollar limit (false after
  retirement), not Redis admission status.
- A project cap reduction below the Usage API spend total returns 409. If the total is unavailable, the reduction returns 503 without saving it.
- `GET /orgs/{org_id}/projects/{project_id}/budget-spend` returns `total`, `data_through`, and daily `rows` grouped by managed key, member, model and benchmark. The total includes the unkeyed group.
- `GET /orgs/{org_id}/projects/{project_id}/key-limits` lists managed-key caps. `PUT` and `DELETE` on the same path with `/{key_id}` set or clear a cap.
- Compare caps with `uv run --frozen python -m projects.backfill_caps --environment dev`. Set the matching `VALKYRIE_STAGE` and migrated Projects `DATABASE_URL`.
- Set `MODEL_GATEWAY_URL` to the source Gateway and `MODEL_GATEWAY_ADMIN_TOKEN` to a Gateway admin session bearer. Add `--apply` only after reviewing the dry-run counts.
- Import each effective allowance with its original start, filling missing starts on matching amounts.
- A different amount or a conflicting start blocks that import.
- `POST /orgs/{org_id}/projects/{project_id}/limit-requests` with `{"limit_dollars": "120", "reason": "full rerun"}` records the requested total in `project_limit_request`.
  - Projects automatically approves increases to an existing limit when the new total is at most $500. Other requests start pending.
- `GET` on the same path lists the project's requests, newest first.
- `GET /limit-requests?status=pending` lists pending limit requests across organizations for live projects, newest first, each with its `org_id`. Tracker serves it to platform admins.
- `POST .../limit-requests/{request_id}/approve` saves the raise's limit as `PUT .../limit` does, and `.../deny` closes it without one. Tracker checks who may decide; this service trusts its token.
- `POST /orgs/{org_id}/projects/{project_id}/key-requests` with the same body files the project's Gateway key request in `project_key_request`, or returns its open one. If the request or the existing project limit exceeds $500, approval requires an explicit decision.
- `GET /key-requests?status=pending` lists every org's key requests, and `POST .../key-requests/{request_id}/approve` or `/deny` decides one.
  - Approval first mints and stores one secret under `projects/gateway-keys/`.
  - A reviewer may supply a positive `initial_limit_dollars` only if the project has no limit. Otherwise approval uses the requested amount and never lowers an existing limit.
  - Activation sends `verifier_hash`, `project_organization_id`, `project_environment` and `changed_at_us` to `PUT /admin/managed-auth/machine/projects/{id}/keys/{request_id}`.
  - That call and the sync worker use `MODEL_GATEWAY_PROJECT_AUTH_KEY`, the shared project auth key the limit-exceeded writes also use. While it is unset, approval returns 503 and changes nothing.
  - The key, request decision, limit, binding and queued activation commit together.
  - If approval fails after storing the secret, retry approval to reuse it. Once the secret is stored, `/deny` returns 409.
- Until `MODEL_GATEWAY_LEGACY_RETIRED=true`, Projects sends unconfirmed limits to Gateway's `PUT /admin/managed-auth/machine/projects/{id}/budget`, retrying the same version every 30 seconds. Archive and restore also update the legacy policy for a bound project.
- After retirement, Projects sends key changes and cap decisions, not dollar amounts. Key sync continues independently of the spend sweep.
- Gateway calls carry `VALKYRIE_STAGE` as `project_environment`, except `smith`, which sends `prod`.
- With these settings, Projects checks spending at startup and waits five minutes after each sweep. Without them, existing project marks stay in effect.
  - Gateway: `MODEL_GATEWAY_URL` and `MODEL_GATEWAY_PROJECT_AUTH_KEY`.
  - Usage API: `USAGE_API_URL` and `GATEWAY_STAGE`.
- `GET /orgs/{org_id}/projects/{project_id}/cost?environment=` returns all-time Tracker run costs and model costs through `through`.
- Key spend counts when its run is not linked to any project. The body includes `tracker_by_type_usd`, `run_model_usd`, `key_model_usd` and `grading_model_usd` beside `total_usd`.
- Projects reads project and sweep spend from the Usage API Function URL with AWS SigV4.
- Single-project reads return HTTP 503 when the Usage API, its export watermark, or AWS credentials are unavailable, and HTTP 409 when `environment` does not match `VALKYRIE_STAGE`.
- The sweep and limit list omit only the affected spend total when a batch item lacks a watermark. Missing spend does not count as zero.
- `GET /orgs/{org_id}/projects/{project_id}/budget?environment=` returns the saved limit, Usage API spend total, and remaining spend floored at zero. The limit and remaining spend are null when no limit is saved.
- `PUT /orgs/{org_id}/raw-key-links` takes `provider`, `account`, `key_id`, and `project_handle`. It replaces the earlier link with the named live project in that org.
- `GET` on the same path lists the org's links with each project's handle, and `DELETE` with the key as query parameters removes one.
- `GET /orgs/{org_id}/projects/{project_id}/keys` and `GET /orgs/{org_id}/projects/{project_id}/keys/{key_id}` read a project's stored key records.
- Archive sends `DELETE` in archive mode, and unarchive sends `PUT` to restore the same key. Revoke and project deletion queue a permanent revoke, which cannot be undone by a late activation.
- For an issued key, an individual revoke waits for Gateway to acknowledge the change. A 503 can mean the key is still usable; the worker retries pending changes.
- A personal owner can retry a pending revoke with the current revision. Both prepared Gateway readers honor permanent revocations; older releases may not.
- Each state change saves a monotonic `changed_at_us` under the project and key locks. The outbox retries the same operation and version until Gateway acknowledges Redis state.
- The periodic worker sends pending writes serially and skips locked projects until a later pass. Gateway downtime and queue length can delay serving convergence.
- Import and reconcile legacy project key bindings before enabling personal key issuance and collection.
- Personal key requests use the locally approved project binding. Each request issues a new key waiting for its owner to collect it.
  - Collect returns the secret once and saves only its hash. An unapproved or archived project refuses collection.
  - In owner mode, rotation keeps the key ID and cap.
    The queued replacement includes the prior verifier and its acknowledged version.

    Mark a zero cap before activation.
  - Projects queues one versioned PUT and retries failed writes. The old secret may still work until Gateway applies it.
  - Set `PROJECTS_PERSONAL_KEY_ISSUER` before issuance. Apply migration `0015a` and reconcile unknown issuers before transferring owner checks.
  - Tracker requires an enabled owner in the company tenant. Projects serializes suspension, restoration, and personal lifecycle changes by owner, then locks affected projects in ID order.
  - Suspension keeps the same credentials and queues archive. Verification restores only eligible credentials and queues activation only for affected keys in nonarchived projects.
  - Revoking an uncollected key sends Gateway nothing.
- `GET /services`, `GET /services/{service_id}`, and `POST /services` manage the services that can own Gateway keys. Service IDs are unique; names may repeat.
- Apply `alembic upgrade head` before importing credentials.
- Run `uv run --frozen python -m projects.migrate_gateway_keys` at the final inventory step below.
  - Set `MODEL_GATEWAY_URL` to the source Gateway and `VALKYRIE_STAGE` to its stage.
  - The importer refuses on `smith`, which shares Gateway environment `prod` with GA Production.
  - The active-key and service inventories require `MODEL_GATEWAY_PROJECT_AUTH_KEY`.
  - Set `PROJECTS_PERSONAL_KEY_ISSUER` and `DESCOPE_PROJECT_ID` to the personal owner directory's issuer and project.
  - The importer preserves key IDs and project attribution for project roots, eligible personal keys, and registered service keys.
  - A project that holds only an approved Gateway request owns the key that request names, as Tracker's hand-over reads it. That lookup uses `MODEL_GATEWAY_MACHINE_API_KEY`.
  - It locks each owning project. A deleted project's key is stored `revoked` and an archived project's key `active`, both queued, so the worker turns them off at the Gateway and unarchive turns the archived one back on.
  - Only personal and service keys recorded as issued in Projects may be absent while eligible, even after rotation. Existing rows keep their unknown origin.
  - Rollback preserves earlier pending activations. On mismatch, stop the switch and reconcile identities before retrying with fresh Gateway and Projects records.
  - It never changes a stored key's project or verifier. A stored key that differs from the Gateway's aborts the whole run.
  - If a suspended imported key lacks its issuer, a matching project, verifier and subject allow issuer repair, never reactivation.
  - If Gateway reports the owner enabled, the validated import commits but the command exits with an error. Reconcile through Tracker and rerun before switching.
  - A conflicting personal project binding aborts the import even when the exported issuer or project is out of scope.
  - On a live project, import stops if Projects has suspended a key whose owner Gateway reports enabled. Reconcile the owner through Tracker and retry with a fresh Gateway inventory.
- Alembic owns the schema: `alembic upgrade head` creates or updates it before the service starts.
- Run it with its own database: `docker compose up --build`, then open http://localhost:8010/health.
- Test it: `uv run pytest`.

## Gateway authority cutover

Prepare all three stages before merging:

- Merging to `dev` deploys Dev core and transfers key management.
- The general `prod` promotion deploys both Bench and Prod.
- Switch shared Gateway admission only after Dev and Bench are ready.
- Switch Prod admission separately.

Before merging or promoting:

- Finish Tracker handovers before closing legacy collection.
- Synthesize the candidate task definitions without deploying them.
- Compare its `DESCOPE_EXPECTED_ISSUER` with the live Gateway issuer and every stored personal-key issuer.
- Confirm its `DESCOPE_ORGANIZATION_ID` matches Gateway's company tenant ID, not an email domain.
- Look up each owner by stored subject in the owner directory. Compare the subject, enabled status and company membership against Gateway's decisions.
- Stop before deployment if any issuer, tenant, lookup or eligibility check fails. Do not change existing key identities to make them match.
- Prepare unused approved roots for runnable projects with `POST /orgs/{org_id}/projects/{project_id}/gateway-key`.
- Match each stored secret to its active verifier and confirm lease issuance.
- Exercise run startup with every class of project credential.
- Identify the core deployment that replaces Tracker and Projects in each stage. Rerunning the same revision can skip both stacks.
- Rehearse the switch including rollback within 20 minutes.

1. At the switch, ask operators to voluntarily pause project, key (including revocation), budget and service administration for at most 20 minutes.
   - Record the start and reserve rollback time. Leave endpoints open.
   - Defer first-key setup for newly funded wallets. Keep existing wallet sync, run starts, leases, in-flight and new calls, and sweeps live.
   - Record both budget flags without clearing them.
2. Reconcile caps using `projects.backfill_caps`.
   - Finish the cap importer's Gateway admin reads before taking the final inventory.
   - Compare project spend starts, key cap periods, totals, and remaining dollars against fresh same-stage records.
   - Stop on missing keys, disputed ownership, or mismatched totals.
3. Stage roots before enabling Projects ownership.
   - Save the running Tracker and Projects task revisions for each affected stage.
   - Run `projects.migrate_gateway_keys` for each affected stage while its Gateway serves legacy credentials.
   - Require matching secrets for every runnable root and zero pending key writes.
   - Merge to `dev` only after verifying Dev and Bench inventories. Recheck both Bench and Prod before promoting to `prod`.
   - The [direct deployment procedure](../../infra/README.md) is for authorized recovery only.
   - Verify `MODEL_GATEWAY_LEGACY_RETIRED=true` on both running services.
   - Verify Projects' `PROJECTS_PERSONAL_KEY_ISSUER` matches Tracker's `DESCOPE_EXPECTED_ISSUER` and the imported owner identities.
   - Confirm Tracker's running `DESCOPE_ORGANIZATION_ID` matches the tenant checked before deployment.
   - Wait for legacy Tracker tasks to drain so automatic wallet setup cannot file more legacy requests.
4. Take the final credential inventory.
   - Ask operators to defer human management reads that can change eligibility until inventory is complete.
   - Fence the old publisher and finish its last publication as described in the Gateway cutover.
   - Rerun the importer for each affected stage to include late keys.
   - Verify fresh `owner_verified_at` values and matching suspension state for every imported personal owner. Keep Tracker refresh running through handoff.
   - Check that the project key list offers owner actions for an eligible owner but not another member. Do not rotate a live key to test this.
   - Sync final suspensions and revocations until Gateway acknowledges every pending change.
   - Verify project attribution, original credentials, run tokens, and disabled keys before switching admission.
   - Check credentials for every runnable project, including last-minute approvals and new wallet-provisioned defaults.
   - Verify that Gateway denies an existing lease for a suspended owner while a healthy sibling's lease still works.
5. Switch admission only after parity.
   - Verify new starts, existing calls, and in-flight requests before directing management back to Projects.
   - On failure, keep administration paused. Restore the previous task revisions for each affected stage, plus the connected Gateway's legacy routes and publisher.
   - Verify each affected stage uses legacy request routing again. Never restore a reader that accepts a revoked key or its run tokens.

6. Record when the window ends.
   - Compare late Gateway audit entries with Projects state for the affected IDs.
   - Reconcile confirmed differences without blindly replaying edits.

Before retiring Gateway's alert snapshot publisher, verify the internal-apps worker separately:

- Compare monitored project IDs, limits and spend starts against a fresh same-stage snapshot.
- Confirm alert delivery and checkpoint continuity. Keep the existing feed current until the replacement takes over.

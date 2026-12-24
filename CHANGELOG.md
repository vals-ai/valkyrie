# Changelog

## v2026.12.23

### CLI

- Show run scores as the benchmark reports them, without a percent sign.

### SDK 0.55.0

- **Breaking:** Return period spend and remaining balance from `projects.budget` instead of lifetime costs.

### Tracker

- **Breaking:** Replace lifetime cost breakdowns with period balances in project budget responses.
- Add an endpoint and a task page field that show an attempt's sandbox checkpoints.

## v2026.12.22.2

### CLI

- Show task outcomes in task lists and details, including zero scores.

### SDK 0.54.3

- Expose task outcomes, scores and run-wide issue counts.

### Tracker

- Auto-approve existing project limit increases to $500 or less and require review above $500.
- Remove the one-time smith migration tooling. The smith stage is unchanged.
- Smith operator secrets refuse reads and policy changes from roles outside smith.
- SMITH_SECRET_READER_ROLE_ARNS lets named admin roles read only Smith operator secrets.
- Report generation and grading outcomes separately, including graded timeouts.
- Retry Daytona v2 sandbox calls after a bad gateway response.

## v2026.12.22

### Tracker

- Skip Budget-paused dispatches in the shared queue so unrelated runs are not blocked.
- Add the `vals_sandbox_pool` provider to choose the host pool for one run.
- Avoid unnecessary scheduling delays during usage stream rotation.
- Return HTTP 400/422 instead of 500 for deeply nested JSON request payloads.
- Return HTTP 400 or 422 instead of 500 for colliding archive paths and invalid task TOML.
- Reject non-positive or non-finite task timeouts and invalid task env names.
- Reject non-absolute or unnormalized task workdir and skills_dir paths.
- Normalize trailing slashes on absolute task workdir and skills_dir paths.

## v2026.12.21.3

### Tracker

- A Vals Sandbox secret can select the host pool. The default placement does not change.

## v2026.12.21.2

### CLI

- Upgrade the TUI trace view with a step heatmap, formatted tool calls, and deduplicated output.

### Tracker

- Allow regrading runs that ended in `ERROR` when their tasks have saved grading state.
- On the `smith` stage, Gateway key requests and run cost sums use the `prod` Gateway environment.
- Run smith Projects and Tracker in Gateway owner mode, without the personal key owner sweep.

## v2026.12.21

### Tracker

- Fix project budgets that failed to save on deployments sharing a Model Gateway environment.
- Fall back to direct artifact upload when curl or unzip is unavailable in a sandbox.
- Validate secret environment variable names at run start and return HTTP 400.
- Reject malformed sandbox provider secrets when saved, mapped, or used to start a run.
- Fail fast with 400 on missing oracle solutions, bad verifier models, or bad agent zips.
- Report Modal permission errors as account rejections instead of retrying.

## v2026.12.19.2

### Tracker

- Fixed a slowdown that could stall sandbox builds in large queues.

## v2026.12.18.4

### Tracker

- Manage project keys and spending limits through Projects.

## v2026.12.18.3

### Tracker

- Presigned download links use SigV4, which KMS-encrypted buckets require.

## v2026.12.18

### CLI

- Clarify when shared model limits pace task starts instead of a default concurrency cap.
- List all benchmark services in JSON when the catalog exceeds 50 entries.

### SDK 0.54.2

- Check more than 50 benchmark services at once.

## v2026.12.17.2

### CLI

- Show why tasks are waiting for model capacity.
- Add commands to view and manage model quota settings.
- Add run and task write actions, command palette, and Trace/Submission tabs to the TUI.
- Add terminal progress, notification, and hyperlink protocol support to the TUI.
- Print web UI links on runs and datasets, and add `--open` to `run start` and `run show`.
- Run `valk tracker start` from any folder, using published Tracker images and Docker.
- Sign in from `valk tui` by pressing `l`, without quitting.
- List saved profiles by name in the `valk tui` Tracker menu.

### SDK 0.54.1

- Expose model admission status and quota settings.
- Let runs, datasets, and groups omit concurrency to use server defaults.

### Tracker

- Pace task starts for enabled models against shared quota.
- Use trained startup and running estimates when Budget is enabled.
- Fix CPU use that grew with every outbound request when Sentry tracing is enabled.
- Fix leaked build reservations when local executor dispatches stop or fail.
- Retry transient Daytona v2 HTTP 503 errors during sandbox operations.

## v2026.12.16

### CLI

- Add --force to valkyrie run retry to retry finished tasks mid-run with --task-ids.

### SDK 0.54.0

- Add an optional `engagement` field to `RunMonitoringRules`.
- Add force=True to client.runs.retry to retry finished tasks mid-run with task_ids.

### Tracker

- Fix 500 errors when listing run tasks with null bytes in evaluation JSON.
- Allow force=true on run retry to reset selected finished tasks while a run is active.
- Retry and surface actionable messages for Daytona disk, memory, and GPU quota limits.

## v2026.12.15

### CLI

- Reject symbolic links in dataset inputs before uploading a dataset.

### SDK 0.53.0

- Reject linked task files and folders during packaging.
- Add `client.projects.create_gateway_session`.

### Tracker

- Prevent read-only credentials from exporting or replacing stored results.
- Limit read-only keys to read access when issuing usage tokens.
- Check sandbox provider support using the dataset selected for the run.
- Stream run output archives and limit individual native output downloads to 25 MiB.
- Limit native output listings to 10,000 files and 1 MiB of metadata.
- Limit project increase requests to 50 pending and 50 per day per organization.
- Limit agent contracts, task configuration and instruction files to 1 MiB each.
- Use stored or deflated ZIP files and remove YAML aliases from agent contracts.
- Bound Dockerfile expansion and report up to 100 incompatible tasks per regrade.
- Apply promo redemption limits across workers and restarts.
- Reject revoked CLI keys and their exchanged sessions on new requests.
- Reject exchanged access keys with more than one tenant.
- Limit request sizes and egress lists, and reject out-of-range run concurrency.
- Apply a statement timeout to uncached usage exploration queries.
- Reject managed credentials in dataset environments and service authentication.
- Add a project gateway-session route for passkey logins.
- Return 4xx validation errors for malformed request inputs and invalid sandbox configs.
- Include human-readable model labels in `GET /models` responses.
- Surface clearer errors for Daytona v2 limits and oversized or symlink artifacts.
- Fix runs that stayed in progress with pending tasks no executor would start.
- Retry failed connections from the executor instead of failing its tasks.
- Fix slow or stalled uploads of large task files to Daytona v2 sandboxes.
- Surface actionable errors for invalid Modal credentials and missing regrade artifacts.

## v2026.12.11.8

### Tracker

- Exclude model registry aliases from the model picker.
- Require your own sandbox provider for custom services and uploaded dataset snapshots.
- Reject unsupported provider mappings and reserved service headers.
- Require an admin login session to change billing settings or charge a saved card.
- Hide other organizations from project-limit lookups.
- Limit reports to 1,000 entries and each run to 100,000 reported costs totaling $1 million.
- Reject cost report attempt IDs over 200 characters and timestamps outside the UTC range.
- Add `[verifier].passthrough` so a verifier can call the Gateway's passthrough routes.
- Allow regrades when a separate verifier replaces an unused agent snapshot.
- Accept inherited passthrough when each step supplies its own models.

## v2026.12.11.7

### Tracker

- Rename the Secrets settings section to Bring Your Own Key.
- Show every new organization member the welcome setup from the first step.
- Show members the sandbox, model access and credits their admins set up.
- Show the free signup credit banner at the top of the welcome page.
- Replace the welcome page's dataset step with an option to use the sample dataset.
- Start the first run in a new project seconds sooner.

## v2026.12.11.6

### Tracker

- Restrict caller-supplied Lambda functions to authorized internal allowlisted names.
- Require HTTPS and public-IP validation for configured Model Gateway URLs.
- Revoke session JWT access after a member is removed from an organization.

## v2026.12.11.5

### Tracker

- Show unmet password requirements during password setup and reset.
- Hide the unavailable SSO sign-in option.

## v2026.12.11.4

### SDK 0.52.8

- Expose built-in resource identity on agents and datasets.

### Tracker

- Suggest only your organization's own spend types and subcategories when creating a project.
- Provide protected starter resources and guide users through first-run setup.
- Refresh task statuses and clarify dataset upload warnings.
- Simplify organization invitation emails to match the sign-in email layout.
- Fix runs of the default Claude Code agent when it is installed under a legacy name.
- Stop agent uploads from delaying new runs in the same organization.

## v2026.12.11.3

### SDK 0.52.7

- Disable background git maintenance during GitHub downloads to prevent lock races.

## v2026.12.11.2

### Tracker

- Hide more models that can't run benchmarks from the new run model picker.
- Hide managed Gateway secrets from the Secrets list and usage endpoints.
- Return run group launches faster by leaving model spend out of the launch's group cost.

## v2026.12.11

### Tracker

- Auto-accept pending invitations on first login and land users in the invited organization.
- Start new organizations with the default agents.
- Provision Vals-provided model keys on the default project and track the wallet balance.
- Hide decision and CLI-only models from the new-run model picker.

## v2026.12.10.5

### Tracker

- Enable the organization usage console by default and resolve staff emails from profiles.
- Seed new organizations with a 10-task starter benchmark during storage setup.

## v2026.12.10.4

### Tracker

- Fix grading of two Terminal-Bench 4.1 tasks that failed on Daytona sandboxes.

## v2026.12.10.3

### SDK 0.52.6

- Add `include_regions` to `providers.list`.

### Tracker

- Expire run artifact download links after 30 seconds instead of 5 minutes.
- Hide Vals-managed model key rows on New Run.
- Choose Vals-provided or your own model keys for each run on New Run.
- List only models with a saved key when a run brings its own keys.
- Optionally include configured regions when listing sandbox providers.
- Let updated default agents use Vals-provided keys for supported models.
- Add Codex to the agents a new organization starts with.

## v2026.12.10.2

### CLI

- Accept custom spend type and subcategory values when creating or updating projects.

### SDK 0.52.5

- Allow string spend types on project creation and update requests.

### Tracker

- Speed up cost-by-project reads for large run histories.
- Allow custom spend types and subcategories for external organizations.
- Reduce dataset validation and publication delays by reusing warm processing instances.

## v2026.12.10

### CLI

- Handle non-expiring access keys in token creation output.
- Confirm that archiving a benchmark also archives its datasets.

### SDK 0.52.4

- Accept None for expires_in_days in create_access_key and return nullable expires_at.
- Add `matches_model_default` to contract `Parameter`.
- Add `etag` and optional `content` to run artifact list entries.
- Task list results include `reward`, `solved_count`, `unsolved_count` and `score_stderr`.
- Clarify benchmark archive and dataset restoration behavior.
- Add project_gateway_enabled to IdentityResponse on GET /auth/me.

### Tracker

- Allow creating non-expiring API keys by passing null for expires_in_days.
- Refuse a run whose agent setting conflicts with the model's required setting, naming the fix.
- Add server-side fuzzy search and archived status filters to list and search endpoints.
- Open small text files on the run Files tab without waiting for a preview request.
- Return who started each run in a run group's details.
- Send organization invitations by email with a link to accept in the web app.
- Run task lists return per-task rewards, solved/unsolved counts and an `outcome` filter.
- Sync upload CORS origins onto existing tenant buckets before issuing upload forms.
- Archive benchmarks and their datasets together while retaining versions and past runs.
- Start queued dataset uploads promptly and stream validation and publication status.
- Allow organization admins to assign or remove the admin role for active members.
- Record the creator's email on new secrets saved from browser and login sessions.
- Fix Create Dataset leaving an empty dataset behind when its first upload fails.
- Add a landing page with a guided demo of a benchmark run.
- Redesign sign-in as a split screen that slides in from the landing page.
- Keep generation credit on its originating task step.
- Report generation timeout without promising evaluation before it begins.
- Fix timeouts on long model calls that send no response for several minutes.
- Enable automatic project Gateway keys for all organizations in hosted mode.
- Hold new self-serve organizations until funded and block Gateway key minting while held.
- Grant org admins the usage:admin scope on org-wide usage tokens.
- Support a platform-default sandbox provider when an organization has none set.
- Send a Valkyrie-branded email for email sign-in links.
- Block custom destinations that resolve to private or metadata IP addresses.
- Reject sandbox provider and managed gateway secrets in contract.secrets.
- Require an org admin or admin user access key to change secrets and sandbox providers.
- Rate-limit organization member invitations to prevent abuse.
- Require organization admin role to bind or send secrets on custom benchmark services.
- Grant signup credits to eligible new organizations on creation.

## v2026.12.8.5

### Tracker

- Retry Daytona v2 image builds when the connection to Daytona drops.

## v2026.12.8.3

### Tracker

- Return a task's ATIF trajectory and a 64 KiB preview of any run artifact.
- Serve run artifact download links as file downloads.

## v2026.12.8

### CLI

- Add `--search` to `valkyrie run list`.
- Start `run start --count` and repeated `--model` as one run group.
- Add `valk group` commands to list, inspect and act on run groups.
- Add `--group` and `--variant` filters to `valk run list`.
- Unpack `agent_output.zip` in `valkyrie run download` when a task has one.
- Use Valkyrie right after `valkyrie login` without running `valkyrie org create`.
- Show earlier task failures with `valk run errors --history --json`.

### SDK 0.51.5

- Include a task's `workdir/` folder when a dataset is pushed.
- Add `runs.archive()` and `runs.restore()` to hide finished runs from run lists.
- Add a `q` filter to run lists that matches every word against run fields.
- Add `client.groups` to launch, list, inspect, stop, retry, resume, archive and restore run groups.
- Add `group_id` and `variant_id` to runs and to run list filters.
- Add a `user_agent` option to `ValkyrieClient` and send `valkyrie-sdk/<version>` by default.
- Unpack nested task ZIPs when downloading run output.
- Add grading spend fields to `RunCosts`, `MonthModelCost`, `ProjectModelCosts` and `ProjectBudget`.
- Add `models` to Harbor `Verifier` to give the grader a token for only the listed models.
- Add `agent_network_mode` and `agent_allowed_hosts` to `HarborTask`.
- Report Harbor tasks with no agent network policy in `dataset_problems`.
- Add `client.usage` to read your org's spend from the Usage API with short-lived tokens.
- Expose organization project requirements in identity responses.
- Expose diagnostic counts on run-group details.
- Add `secret_names`, `uploaded_by` and `source_url` to `AgentEntry`.
- List task failures with `client.benchmarks.error_history`.
- Add `created_at`, `updated_at` and `created_by` to `SecretEntry`.

### Tracker

- Build Dockerfile sources on the Vals Sandbox provider.
- Retry a rate-limited file upload or command start on Vals Sandbox.
- Start the separate verifier image build at task setup on Vals Sandbox.
- Run Docker Compose tasks on the Vals Sandbox provider.
- Omit unmeasured generation timing from run result exports.
- Copy a task's `workdir/` folder into the working directory before the healthcheck runs.
- Fail a `daytona_v2` run up front when its benchmark service is too old to use that provider.
- Add run archive and restore, and an `archived` filter on run lists.
- Add a `q` text search to run lists.
- Accept Descope session cookies from allowed browser origins.
- Add run groups that launch several models and repeats together and roll up their results.
- Match run search words against the run's group name.
- Restore file transfers and commands for private Sandbox deployments.
- Automatically retry infra and grader errors, up to 3 times per task.
- Save agent_output.zip alongside agent_output.tar.gz for tasks and steps.
- Rerun a benchmark's tasks on a new executor when its executor stops mid-run.
- Replace a Vals Sandbox sandbox that fails to start for a platform reason, up to 3 times.
- Add `agent_output_zip_url` to task artifacts when a task's output has a zip copy.
- Add `include_zip_outputs` to run output downloads to leave out zip copies.
- Report grading spend beside model spend on run costs, project model costs and budgets.
- Fix Daytona v0 exec hanging and retrying commands that run longer than 350 seconds.
- Accept install-issued OIDC access tokens in customer deployments.
- Add `POST /usage-tokens` to get a 15-minute read token for your org's usage data.
- Fix self-hosted Trackers rejecting Daytona and Modal sandbox providers.
- Add per-run, per-attempt and month-to-date cost breakdown routes.
- Refuse to start or resume runs while the organization's prepaid balance is $0.
- Stop an organization's running runs when its prepaid balance reaches $0.
- Add `tail` to task log reads to return a task's newest lines in one request.
- Compress large API responses for clients that accept gzip.
- Load the project costs report faster for long date ranges.
- Load the runs-list filter options faster.
- Speed up project budgets and run cost totals for projects with many runs.
- Load model spend for all projects on the Projects page in one request.
- Include total error-signature and long-running task counts in run-group details.
- Add opt-in strict egress for supported sandbox tasks.
- Explain when Valkyrie stops a run because its balance is empty.
- Keep task pages complete when tasks share the same sort values.
- Add search, useful filters and pagination to Members, Secrets and API Keys.
- Show secret usage and API-key creator, creation time, last use and permissions.
- Display missing table values as a left-aligned dash across Valkyrie platform views.
- Keep table heights stable so pagination and controls below tables do not shift.
- Report a missing Daytona sandbox file by its path, not as a lost sandbox.
- Return each agent's secret names, uploader email and GitHub source from `GET /agents`.
- Show API keys on Settings by the start of the auth key and find them by pasting it.
- Keep tables and pagination steady while switching pages, filters, or date periods.
- Return an agent's contract parameters and secret names from its contract route.
- Prefill New Run agent parameters, required markers and defaults from the agent contract.
- Search projects, benchmarks, datasets, versions and agents when starting a run.
- Refuse a Daytona secret that can't read sandbox costs, with the fix in the error.
- Create an organization named after your email the first time you sign in.
- Add `GET /project-limits` to list project limits and when their spend starts counting.
- Charge runs that cost under a cent instead of billing them $0.
- Add an `order_by` parameter to list run groups oldest or newest first.
- Open the organization you last used at sign-in instead of asking you to choose one.
- Load the agents list faster for organizations with many agents.
- Add `include_model_spend` to run-group list and detail to skip model spend.
- Load the Secrets list faster.
- Return run log search results faster.
- Return each benchmark's active dataset count in benchmark responses.
- Rename the "Preview New Run" buttons to "New Run".
- Load the API Keys settings page faster.
- Keep Valkyrie tables visible across loading and empty states.
- Standardize empty spend views and refresh controls in Valkyrie.
- Add default agents to the agent library of each new organization.
- Fix projects created with a budget showing no spending limit.
- List recorded failures even for tasks that later succeeded.
- Fix phone layouts for dialogs, tables, filters, the New Run form and dataset previews.
- Allow runs on your own model and sandbox keys to start when your balance is empty.
- Show who created each secret and when it was created and last updated.
- Show Usage & Credits in the console for every existing organization.
- Cancel the wait for a failed agent's archive command after 10 minutes.
- Refuse organization IDs that match Valkyrie's own URL paths, such as `assets`.
- Remove inherited Gateway settings from the oracle agent’s task environment.

## v2026.12.2

### CLI

- Preserve benchmark-owned metadata when reporting successful dataset rescores.
- Rename `valk tracker list/add/use/remove` to `valk profile`. The old names still work.
- Rename `--tracker` to `-p`/`--profile`, and accept it before or after the command.
- Add `VALKYRIE_PROFILE` to pick a saved profile by name for one shell.
- Add `--use` to `profile add` to save and select a profile in one step.
- Warn when an environment variable overrides the profile or login chosen with `profile use`.
- Report `[verifier] result_file` in `valkyrie dataset check`, since Harbor rejects it.
- Run `metric.py` on synthetic and `--rewards` Harbor rewards in `valkyrie dataset check`.
- Check `samples/details.json` in `valkyrie dataset check`, and warn when no sample is given.

### SDK 0.46.0

- Allow filelock 4.x.
- Add `check_harbor_dataset` and `run_metric` to run `metric.py` on sample Harbor rewards.
- Add `write_grader_output` to write a grader's `details.json` and `reward.json`.
- Add an optional `metric_context` object to `TaskEvaluation`.

### Tracker

- Support task results and structured scores in native dataset metrics.
- Retain declared verifier records for native dataset tasks.
- Apply up to one hour of confirmed overhead credit to eligible new DEV and BENCH tasks.
- Block clients that send more than 20,000 requests in 5 minutes from one IP address.
- Limit each API key or access token to 2,000 requests a minute.
- Fix Daytona v2 commands failing when the connection drops while the command starts.
- Price Tavily search credits that agents report, so agents no longer hardcode the rate.
- Fix Modal tasks failing at start when the task image sets no command.
- Add a `vals_sandbox` provider that sends sandbox calls to a Vals Sandbox server.
- Daytona v2 runs above about 128 concurrent sandboxes no longer fail tasks on refused requests.
- Fix Modal sandboxes reserving twice the requested vCPUs.
- Fix compose tasks on vals_sandbox that fail to install packages or reach sidecars.
- Give project Gateway keys to organizations whose Descope tenant has `valsmith: true`.
- Support access keys managed within a self-hosted deployment.
- Add OIDC bearer-token sign-in for self-hosted deployments.
- Reject self-hosted access keys shorter than 32 characters.
- Load sandbox providers from installed packages.
- Preserve caller environment values in benchmark-service setup commands.
- Add `[egress] run_through_proxy` and `run_inspect` settings to `task.toml`.
- Fix dataset task setup failing when the run passes setup environment variables.
- Keep artifact collection working after an agent deletes its working directory.
- Let org admins approve or deny their own org's project limit requests.
- Start dockerd once more in a compose task when it exits before it is ready.
- Fix Modal sandboxes getting half the CPUs that a task requests.

## v2026.11.27

### SDK 0.45.3

- Allow filelock 4.x.

## v2026.11.24.2

### CLI

- Stop `valkyrie dataset check` flagging empty verifier `mcp_servers` or `skills_dir` settings.
- Rename `run start --slice` to `--task-range`. `--slice` still works with a warning.

### Tracker

- Fix large regrade starts timing out with a 504 after the run was already created.
- Retry tasks automatically when the agent reports a hung command, up to three times.
- Fix Daytona v2 tasks failing or leaking sandboxes on rate limits or dropped connections.

## v2026.11.24

### Tracker

- Allow regrades after the source run's agent-only secrets are deleted.
- Report missing regrade grading secrets before creating a run.
- Reject regrades of tasks that grade in the agent sandbox before creating a run.
- Report a JSON secret missing a required key as a 400 with the command that fixes it.
- Save each dataset task's grader output as `verifier_output.tar.gz` after grading.
- Use your org's copy of a saved service secret before the shared one.
- Regrade older runs from their saved agent output when a declared artifact wasn't saved.

## v2026.11.23

### CLI

- **Breaking:** Keep the default Tracker on `login`. Run `valkyrie tracker use NAME` to switch.
- Start SDK-backed commands and their `--help` faster.
- Deprecate `run fetch` and `run status` for `run show`, and `--connect` for `--follow`.
- Deprecate `run output`, `outputs` and `artifacts` in favor of `run download` and `run files`.
- Deprecate `run retag` and `run shed` in favor of `run update --project` and `--shed`.
- Add `--json` and `--jsonl` to every data command and deprecate `--format`.
- Deprecate `--agent-name`, `--benchmark-name`, `--order-by` and `--task-ids-file`.
- Old command and flag names still work and print a warning naming the replacement.
- Add global `--version`, `--tracker`, `--verbose` and `--no-color` options.
- Add `completion bash|zsh|fish|nu` with descriptions for each command and flag.
- Retry `run start`, `retry` and `resume` once when the Tracker returns 503.
- Show errors as a headline, a detail line and a `try:` command to run next.
- Show lists as aligned tables that truncate long text on narrow terminals.
- Add `--page-size` and `--wide` to `run list`, whose pages now fill the terminal.
- Show `--follow` progress in a live display that leaves the terminal clean on Ctrl+C.
- Use one color, glyph and label for each run status across the CLI and TUI.
- Answer confirmation prompts with the arrow keys, Enter, `y` or `n`.
- Add `valkyrie tracker` to save Trackers by name, with `local` built in.
- Install on Python 3.13 and 3.14.
- Accept dataset runs in `valkyrie run regrade` with `--dataset BENCHMARK/DATASET`.
- Accept old `--format` values in any case, such as `--format JSON`.
- Start a local Tracker from a checkout with `valk tracker start`.
- Show one line per task error in `run errors`, with `-v` for full tracebacks.
- Show one upload count while `dataset install` and `dataset push` upload tasks.
- Say `(no sign-in needed)` in `valk whoami` on a local Tracker.
- Keep the saved Tracker name from `--tracker` in suggested next commands.
- Show each task's last log time in `valk run tasks` and allow `--sort last_log_at`.

### SDK 0.45.1

- **Breaking:** Save logins under `XDG_CONFIG_HOME` when it is set. Run `valkyrie login` again.
- Load models and the HTTP client on first use, so `import valkyrie.sdk` is faster.
- Add the `dataset` task failure category.
- Add `last_log_at` to run task models.

### Tracker

- Stop retrying sandbox requests that the provider always refuses.
- Fix Daytona v2 runs failing to start the separate verifier sandbox.
- Fix Modal runs failing at setup when a task allows a wildcard hostname.
- Run dataset tasks whose image sets a non-root user.
- Accept dataset tasks that declare more than 20 artifacts.
- Read a task's working directory from Dockerfile variables, heredocs and build stages.
- Run the verifier from the image's working directory and let any user write its logs.
- Let agents and oracle solutions on dataset tasks import files from their own folder.
- Let agents reach their model when a dataset task restricts network access.
- Let agents create output folders under `/logs` on images that run as a non-root user.
- Let agents write to log folders their install created on images with a non-root user.
- Regrade a dataset run's graded tasks from their saved artifacts on another dataset version.
- Start tasks whose benchmark service returns a sandbox checkpoint as the source.
- Report missing required agent outputs as agent failures.
- Fix tasks restored from Daytona v2 memory checkpoints being rejected for fresh env.
- Fix Daytona v2 files checkpoints failing when taken right after a sandbox starts.
- Read `.env` at the checkout root as the local secrets file by default.
- Mark tasks errored when a local Tracker stops mid-run so they can be retried.
- Reject folder datasets with an invalid `task.toml` before the run starts.
- Hide image pulls and access logs in `valk tracker start` output.
- Add `make local-stop` and `make local-reset` for a local Tracker.
- Name the missing key and how to recover when `.env` lacks an agent secret.
- Fix Daytona v2 checkpoints failing while a just-started sandbox finishes booting.
- Fix Daytona v2 memory restores failing while the saved network policy is still applying.
- Use the newest project's Gateway key when retrying or resuming a retagged run.
- Grade tasks whose verifier starts in a folder that the agent's artifacts replace.
- Record the time of each task's latest log line.
- Add `snapshot` and `snapshot_target` to dataset task environments to start from snapshots.

## v2026.11.20

### CLI

- Add `valkyrie dataset check` to list Harbor dataset problems before pushing.
- Report MCP servers and skills folders the Tracker would refuse in `valkyrie dataset check`.

### SDK 0.42.0

- Add `valkyrie.sdk.harbor_dataset` to write and check Harbor datasets.
- Add `client.projects.budget()` and `client.costs.run()`.
- Let `HarborTask` declare MCP servers and a skills folder for the agent.

### Tracker

- Report a missing secret as not set, with the command to set it.
- Show clearer wording and a fix in the wrong-region secret error.
- Fix runs whose model calls its provider directly failing on a Model Gateway token error.
- Reject a companion model the Model Gateway doesn't serve before the run starts.
- Fix limit-request access with organization IDs and current administrator roles.
- Create and manage sandboxes itself for benchmark services that opt in.
- Add a `resource` field to each row from `/costs/sandbox-rows`.
- Add dataset task search, file listing, and text previews for exact versions.
- Let any benchmark service report run costs into the run's cost ledger.
- Allow self-serve creation of up to 10 admin organizations per login.
- Add `[verifier].models` so dataset verifiers call Gateway models with a grading token.
- Add browser ZIP uploads with a task preview before publishing a dataset version.
- Refuse exchanged user-key sessions after the key owner leaves the organization.
- Add `GET /projects/{handle}/budget` to read a project's limit and all-time spend.
- Add `GET /benchmarks/{id}/costs` to read a run's costs by type and resource.

## v2026.11.17

### SDK 0.39.0

- Add `project` to `FetchBenchmarksRequest` and three fields to `BenchmarkTableRow`.
- Add `client.projects.get` and `client.costs.by_project`.
- Add `client.costs.project_model` with the `ProjectModelCosts` and `MonthModelCost` models.
- Add a `project` argument to `client.runs.filter_options`.

### Tracker

- Support dataset scoring scripts (`metric.py`) in every deployment.
- Pass the MCP servers and the skills folder that a benchmark service reports to the agent.
- Add the `{task_dir}` launch command value for the task folder that a benchmark service reports.
- Add a `project` filter to the run list and the run list filter options.
- Show each run's project, hosted dataset version and whether it ran a task subset.
- Add `GET /projects/{handle}` to read one project by its handle.
- Fix runs failing to read organization secrets referenced in a task's verifier env.
- Add `GET /costs/project-model` for a project's model spend per month.
- Org members can file a project's limit raises, and platform admins approve or deny them.
- Fix the run list's dataset filter and options for runs on hosted datasets.
- Org Valkyrie Admins and platform admins can set a project's spend limit.
- Show why a secret can't be read and how to fix it in run and task errors.
- Scale demand-scaled benchmark services in and out by setting their autoscaling floor.
- Lets platform admins list and decide every org's limit raises.

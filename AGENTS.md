# ReproQ Django Agent Guidelines

## Assign work by outcome

Define success against a specific input. For behavior changes, include a
case that should fail. Challenge assumptions with evidence. If blocked,
try another approach within scope, finish independent work and report the
missing prerequisite. Ask before changing the requested outcome.

When authorized and useful, delegate to one subagent, or two for independent
tasks with disjoint files. Honor lower limits. Reviewers count toward the cap and
work one at a time. No nested delegation. The coordinator owns shared files
and integration.
Give each agent the goal, base revision, allowed paths, constraints and check.
Return findings or a diff with evidence, limitations and any needed decision.

For example, follow one logical operation from enqueue through a lost
acknowledgement and retry. Verify active deduplication separately from the
business effect. Use a stable operation ID and a transaction, provider
idempotency or reconciliation as appropriate. A specification hash alone
cannot prove exactly one delivery. See [task identity and effects](docs/determinism.md).

## Main Authority and Task Closeout

- `origin/main` is the sole integration authority. Inspect live remote main, existing branches/worktrees, dirty changes and ownership before work. Prefer one checkout with disjoint agent file ownership. Temporary isolation requires an explicit owner/base/purpose; do not create recovery checkouts or chains of dependent review branches.
- Promptly land coherent changes after independent adversarial review and applicable checks. Merge or fast-forward to `main`, push and verify the live remote commit. Publishing a package or deploying a consumer remains a separate gate.
- Before ending a normal task turn, leave one checkout on `main`, local `HEAD` and `main` equal to live `origin/main`, a clean working tree and no remaining task branches locally or remotely. Close completed PRs and remove superseded branches/worktrees during the task.
- Reconcile unique commits and dirty/untracked work before removal. Preserve needed source data, provenance, qualification receipts and deliverables in canonical locations and verify custody. Do not discard unfinished/other-owned work or published tags/releases/assets to force a clean result.
- Run TEA Data's canonical read-only `scripts/check_workspace_closeout.py` across the task repositories and workspace clones. Standalone clones without that tool must perform equivalent Git inventory, cleanliness, branch and live-remote checks. Audit failures remain unresolved work. The audit does not merge/delete or certify tests. If safe closure needs authorization/authentication or another owner, report the exact retained state and blocker.
- Keep this policy synchronized across the four TEA Data/ReproQ repositories, without competing cleanup scripts or destructive automatic hooks.

## Landing Review Gate

Use the [Elephant & Goldfish Model](https://github.com/google/elephant-goldfish-model) for every planned change before implementation. Scale the design to the change. Give one fresh Goldfish the draft, applicable standards, and the context needed to challenge it. Record the decisions and use the acceptance criteria to choose checks. Run reviewers one at a time.

Require independent adversarial review of the exact landing diff. After each repair that affects correctness, data integrity, security, or operations, review the repair and adjacent paths that could repeat the failure. Repeat until the exact diff has no open actionable findings. Reuse checks whose inputs still match. A separate broader audit may look for independent failure modes beyond the changed paths.

## Integration Integrity
- Ensure the Django schema and logic remain compatible with the Go `reproq-worker`.
- Use `uv` for all Python commands (install, migrations, tests).
- Run `make check` for locked Ruff and pytest with the dev extra.
- Before landing Python compatibility or dependency changes, run both locked local checks on Python 3.12, 3.13, 3.14, and 3.15: `uv run --isolated --locked --extra dev --python <version> ruff check .` and `uv run --isolated --locked --extra dev --python <version> pytest`. Keep each interpreter's environment isolated and verify the installed package versions; a classifier alone is not compatibility evidence.

## Observability & API
- Enhance `reproq_stats_api` to provide high-level insights (e.g., periodic task status, worker health).
- Ensure the TUI metrics proxy is secure and performant.

## Worker Lifecycle
- The `python manage.py reproq` command is the source of truth for worker management.
- Check the default Worker tag in `src/reproq_django/worker_install.py` against verified platform artifacts. For a pair change, exercise `uv run python manage.py reproq doctor` in a configured consumer and check executor protocol and schema before a real task. Keep the queue DSN separate from the business DSN.

## Documentation & Release
- Keep `GEMINI.md` updated with any changes to the task schema or executor logic.
- Preserve published migration bytes and append necessary forward migrations.
  Committed Django migrations are the sole queue-schema DDL authority; never
  add an independent SQL initializer or automatic table repair. Historical
  schema adoption must verify a supported full catalog and migration history
  before an explicit audited reconciliation. This necessary forward migration
  policy supersedes the former one-file preference.
- Update version strings together (`pyproject.toml` and `src/reproq_django/__init__.py`) when releasing.
- Preserve published tags, releases, and assets for reproducibility. Retire obsolete current code and active artifacts instead; never move a released tag or replace published assets.

## Render Env Var Safety
- The Render API `PUT /services/{id}/env-vars` **replaces the entire env var set**.
- Always `GET` the current env vars first, compare with `render.yaml`, and only then apply changes.
- Never assume a partial update; verify you are not deleting required keys (e.g., `PYTHON_VERSION`, `DATABASE_URL`).

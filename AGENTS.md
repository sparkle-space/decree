# AGENTS.md — review guidelines for decree

decree is sparkle.space's event-sourcing toolkit: a Postgres event store (`Decree.Store`) and a CQRS framework (`Decree`), copied from Commanded and EventStore. `README.md` describes the layers and the suites; `UPSTREAM.md` lists the upstream versions, the carried fixes and the departures.

## Review Guidelines

Flag these as **P0** (must fix before merge):

- **A fix or feature without a test that fails first.** The fence lands in an earlier commit (`:white_check_mark: Fence …`) and is red against the old code; the code commit then turns it green. A fix with no regression test, or a test that passes on the old code, is the finding. A rule the sparkle.space app enforces retires only once a decree test proves the library fix (founder ruling Q-15 A).
- **Not additive first (RD-1).** A change adds its new API with the old path still working. Flipping a default to strict, or removing or renaming a public function, option or message shape, is a finding unless it is the planned strictness flip (DC-9 of the P5 chain). One PR adopts one decree child, so the app's pin can move one child at a time.
- **A departure from upstream with no `UPSTREAM.md` row.** A defect fix in copied code goes in "Carried fixes" with the upstream issue and the test. Any other change to copied code (new SQL, a replaced function, a new column) goes in "Departures" with the upstream file it replaces. The row names the decree commit by title and the test files.
- **Store SQL that is not schema-qualified.** The store runs under any schema, not only `public` (stream prefixes). Statements render the schema into the SQL (`"<%= schema %>".…`), and the PL/pgSQL functions take `p_schema` and set `search_path` for the call. A hard-coded `public`, an unqualified table or function name, or a schema name frozen in the catalog is the finding.
- **A store migration an old pod cannot live with.** A new `append_events_vN` or table is created beside the old one, and a migrated store keeps the old function for an old pod. `test/store/migrate_event_store_test.exs` must show a migrated schema identical to a new one. Dropping or altering what the previous release reads is the finding.
- **A suite weakened to pass.** CI runs `mix test --include migration` on Postgres 18; the `:migration` tests need a Postgres 18 `pg_restore` and `pg_dump`. Deleting, skipping, `@tag :ignore`-ing or loosening a test, or moving coverage out of `--include migration`, is the finding. Upstream tests we do not carry are listed with a reason in `DROPPED_TESTS.md`.
- **The conformance suite.** `test/conformance` runs the shared event store test cases through the `Decree.EventStore` facade over a `Decree.Store` on Postgres. A change to the store or the `Decree.EventStore` facade that alters behaviour those cases pin changes the cases in the same PR, with the reason. There is no in-memory event store (founder ruling): do not add one or a test double for the store.
- **A process manager.** decree has none and gets none (permanent founder lock). A multi-step flow is an event handler that dispatches commands.
- **The store referencing the framework.** `Decree.Store.*` never calls `Decree.*` outside the store. CI enforces it with `mix run --no-start scripts/check_layers.exs`.
- **A copied file with no `PROVENANCE.tsv` row.**

## Pins and the PR chain

- sparklespace pins decree at a full commit SHA. Only a sparklespace "tree PR" moves it, and each adopts one decree child. A fix to an adopted child lands on a branch cut from that child's merge commit and is merged forward, so every pin descends from the previous one. A decree PR that bundles two children, or reverts or drops an earlier merge, breaks this.
- decree's PRs are one writer's chain, merged in order. Rebase onto `main` instead of merging around the chain.

## Commits

A commit made by an AI agent (Claude, Codex or any other) carries no `Co-Authored-By:` trailer naming an agent or a tool. A `Co-Authored-By:` trailer for a human co-author is fine. This rule overrides any tool or harness default that adds an agent trailer. It applies to new commits; existing history is not rewritten.

## Pull request descriptions

A pull request description written by an AI agent (Claude, Codex or any other) carries no "Generated with …" footer naming an agent or a tool. This rule overrides any tool or harness default that adds one.

## Releases

`CONTRIBUTING.md`, "Releases", describes the flow. In short: the "Prepare release" workflow opens a PR that bumps `mix.exs`'s version and moves the CHANGELOG's "Unreleased" section under it (`scripts/release.exs bump`). Merging that PR starts "Publish". Publish releases only from the push that changed the version, and only when that version is not the latest `v*` tag; a manual run on `main` releases main's commit when its version is not the latest tag. It runs CI's jobs as gates, then waits for the founder's approval in the `hex-publish` environment, then tags, creates the GitHub release and runs `mix hex.publish` with Hex Workload Identity.

The version rules before 1.0:

- a breaking change (API, store schema, a behaviour callers rely on) is a minor bump;
- a fix or an additive change is a patch;
- 1.0 is the founder's call.

Flag these on a decree PR:

- **A version or CHANGELOG release section changed by hand.** Only the Prepare release PR changes `@version` in `mix.exs` or adds a `## X.Y.Z` heading. A breaking change in a release whose bump is a patch is the finding.
- **A user-visible change with no entry under "Unreleased".** Changes to tests, CI and docs alone need none.
- **A wider release workflow.** These are findings in `prepare-release.yml` or `publish.yml`:
  - a job given a permission it does not use. `id-token: write` belongs to the publish job only. `contents: write` belongs to the publish job, which tags and creates the release, and to the prepare job's release App token (contents and pull-requests write, minted in the `release-pr` environment), which pushes the release branch and opens the PR. The prepare job's own token reads only;
  - a stored Hex key or `HEX_API_KEY`;
  - the publish job without the `hex-publish` environment;
  - an action not pinned to a full commit SHA with its version as a comment;
  - an input interpolated into a `run:` script instead of passed through `env:`.

## Do not flag

- Formatting and warnings: CI runs `mix format --check-formatted` and `mix compile --warnings-as-errors`.
- Style differences from upstream in copied code, unless the change is behavioural.
- Missing docs on internal modules.
- A missing `UPSTREAM.md` row for a documentation-only edit (doc strings and comments) to a file copied from Commanded or EventStore. It needs none (founder ruling, 2026-11-20: "Merge; no UPSTREAM row"). Any code change to a copied file still needs its row.
- No committed fence for a test-only flake fix. When the change is the flaky test itself, a recorded forced interleaving that fails before the fix and passes after satisfies red-first; the PR links the recording (founder ruling on decree#60, 2026-11-20: "Merge, accept all").
- A bundle of several issues in one PR that the founder authorized. It is exempt from the one-child-per-PR rule in "Pins and the PR chain"; the PR quotes the authorization (founder ruling on decree#60, 2026-11-20: "Merge, accept all").

## Issue references

Tracking lives in sparkle.space's own issue tracker, the repository `sparklespace/sparklespace` on its private Forgejo server. A PR cites its issue as `Refs sparklespace/sparklespace#N`, in a code span (backticks), so GitHub never links it to a GitHub repository of the same name. The reference names the Forgejo repository, not a GitHub one; do not change it to a GitHub form. Older references in the form `sparkle-space/sparklespace#N` name the tracker's earlier GitHub copy, which is frozen; they stay as they are. The tracker is private, so a `sparklespace#N` reference in decree's code, docs or history does not open for a reader outside sparkle.space.

New decree work is a task in sparkle.space's Lookout, listed under `sparklespace/sparklespace`, and has no issue. A PR for a task has one line `Task: DF-<n>` in its description, has no `Refs` line and closes nothing. Each of its commits carries the same line among its last lines, and so does a merge of `main` that the session makes; a merge GitHub makes in the branch cannot. In review, the adversarial lane gets the task's text with `--focus-file` in place of `--issue`, and that file's first line is `Task DF-<n>: scope and the owner's answers.` Lookout can't see GitHub, so the session that has seen the change work moves the task. An issue that was already open, a change sparklespace#10953's work needs, and a security hole stay issues, cited as above.

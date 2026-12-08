# Changelog

decree follows [Semantic Versioning](https://semver.org). Until 1.0, a minor version (0.2.0) may change the API or the store schema, and its entry here says what changed and how to upgrade. A patch version (0.1.1) does neither. Depend on `~> 0.7.0` to take patches only.

## Unreleased

## 0.7.2 (2026-12-08)

- **Added: public API for an aggregate's or a handler's running process, an aggregate's stored state, and a handler's subscription name and child spec.** A caller outside decree that finds a running aggregate or event handler, checks a resident aggregate's version, folds an aggregate's state outside its process, reads an aggregate's own snapshot declaration or recognises a handler among a supervisor's children needed functions and modules whose docs were hidden. They are now documented, with specs: `Decree.Aggregates.Aggregate.name/3` and `aggregate_version/3,4`, `Decree.Registration.whereis_name/2`, `Decree.Aggregate.declared/1`, `Decree.Event.Handler.name/2,3`, and `Decree.Event.Handler.Supervisor` with the shape of a handler's child spec at each concurrency. Two functions are new. `Decree.Aggregates.Aggregate.durable_state/3` folds an aggregate's state from the store, snapshot first, in the caller and without its process, and answers `{:ok, aggregate_version, aggregate_state}`, `{:error, :key_unknown}` or `{:error, :unknown_event_type}`; a cold `aggregate_state` folds through it, with the same answers and exits as before. `Decree.Event.Handler.subscription_name/1` answers the name a handler's subscription is keyed by, for its `:name` option; `parse_name/1` still answers the same. Nothing that existed changes.
- **Added: `reset_subscription/3` on an event store, which resets a persistent subscription to replay from origin under its advisory lock.** A subscription delivers only while its instance holds an advisory lock keyed by its row's id, so deleting the row while an instance holds that lock leaves the holder delivering beside the next subscriber to a new row. `reset_subscription(stream_uuid, subscription_name, opts)` replaces the row without that window, on a connection of its own. In one transaction it deletes the row, inserts a fresh one at 0 and takes the fresh row's lock; the row it deleted is the old one, so a concurrent reset of the same subscription is waited for like any holder. It then waits for the old row's lock (`:wait_timeout_ms`, `:poll_interval_ms`), calls `:while_fenced` while it holds both, and releases both. It answers `{:ok, %{old_subscription_id: id | nil, new_subscription_id: id}}`, `{:error, {:subscription_locked, old_id}}` when the old lock is still held at the timeout, `{:error, :lock_lost}` when its own session, and so its locks, was lost before `:while_fenced` would run, or `{:error, :lock_lost_while_fenced}` when the session was lost while `:while_fenced` ran (the callback has run, but was not fenced throughout). It stops no subscription and announces no release. An unknown option raises an `ArgumentError` before anything changes. `Decree.Store.Tasks.Migrations.available_migrations/0`, the store schema versions a release migrates to, is now documented. Nothing that existed changes, and the store schema does not change.

## 0.7.1 (2026-12-08)

- **Added: a public API to read a decision's query items as its dispatch does.** A caller that folds a decision's state outside its dispatch needs to parse the decision's query items, read each item's tags and tell a tag's kind, the same way the decision's own read does, and that needed modules and functions whose docs were hidden. `Decree.Query.parse/1,2` checks a decision's or a rule's items, with `keys:` set as the dispatch sets it, and answers each item with its `key:` and `replay:` taken off (`t:Decree.Query.parsed_item/0`), or `{:error, :invalid_query}`. `Decree.Query.item_tags/1` reads an item's tags, and `Decree.Store.Query.tag_kind/1`, now documented, tells a tag's kind. They are the functions the dispatch itself runs, so the two reads cannot drift apart. Nothing that existed changes.

## 0.7.0 (2026-12-07)

A behaviour callers rely on changes, so the next release is a minor: a typed decode keeps nested map keys as strings. No public function is removed or renamed, and no store schema changes.

- **`Decree.Serialization.JsonSerializer` no longer creates atoms from a stored payload's keys.** With a `type:`, `deserialize/2` decoded with Jason's `keys: :atoms`, so every object key at every depth of an event's or a snapshot's JSON became an atom on every read. Atoms are never collected, so a payload whose nested keys vary (keys a user names, ids used as keys) grew the atom table with each new key until the node reached its limit. It now decodes with string keys and maps only the top-level keys that name a field of the target struct onto that struct's existing field atoms. A top-level key that names no field is dropped, as `struct/2` dropped it before. Nested maps keep string keys, at any depth and inside lists. Snapshots decode through the same path. The untyped decode (metadata) is unchanged. A `Decree.Serialization.JsonDecoder` implementation now receives string-keyed nested maps.

### Upgrading from 0.6.x

Stored events and snapshots are unchanged; only the in-memory form of a decoded nested map changes. Before moving, make every reader of a nested map in a decoded event or snapshot read string keys (`map["field"]`): an atom-key read (`map[:field]`, `map.field`, a pattern such as `%{field: _}`, `struct(Mod, nested)`) now finds nothing, or raises. A value an aggregate builds in memory and applies during `execute/2` keeps the keys it was built with, so a fold that sees both an applied event and a decoded one reads both forms. While a fleet runs 0.6.x and 0.7.0 side by side, an instance on 0.6.x still decodes nested keys as atoms, so make those readers take both forms first, deploy, then move to 0.7.0.

## 0.6.3 (2026-12-03)

- **A decision's or a rule's build checks read the module as it is finished, so a definition another `use`'s `@before_compile` adds counts.** decree ran them in its own `@before_compile`, and a hook registered after it, by a `use` after `use Decree.Decision` or `use Decree.Decision.Rule`, ran too late for them to see. A `followup_query/3` such a hook defines now runs its second read, on a decision and on a rule: `__decision__/0` and `__rule__/0` said `followup_query?: false` for it, so the dispatch silently skipped it. They now read it off the loaded module when called, as `evolve_keys?` is. A decision's `command_window_ms/0` from such a hook now builds, where the build failed saying it was not defined. What such a hook adds that the module may not have builds with a warning, where it built with none: on a rule `evolve/2`, `decide/2`, `admit/2`, `scope_tags/1`, `initial_state/0`, `command_window_ms/0`, `handle/2` or `Decree.Event.Handler`, and on a decision `handle/2` or `Decree.Event.Handler`; a rule's `evolve/3` from such a hook warns as one in the module does. The same written in the module still fails the build, and a rule's `evolve/3` still warns once. Nothing that built before fails now.
- **A stream subscription no longer takes a hard-deleted stream's late batch for the recreated stream's.** The publisher reads a batch of events when their append is notified and sends it after, and nothing in the message said which stream it was read from. A batch of a stream hard deleted in between could reach a stream subscription after it had read the recreated stream under the same uuid: numbered next, it was delivered as the recreated stream's event; otherwise its position was kept, and the subscription never settled, reading the recreated stream again and again. Now a stream subscription's process receives each batch, and each position notice, with the id of the stream it was read from, and a stream subscription that knows its stream's id reads the stream's id now when a batch names another: it follows the stream when the one it followed is gone, and drops the batch, keeping nothing of it, when it is still there. A subscription to `$all`, a query subscription, a process subscribed with `subscribe/2` and an aggregate receive the same messages as before. (sparkle-space/sparklespace#9811)

## 0.6.2 (2026-12-03)

- **A stream subscription that subscribed before its stream existed no longer loses the first events of a stream recreated after a hard delete.** The publisher reads a batch of events when their append is notified and sends it after, so a batch could reach a stream subscription after its stream had been hard deleted. A subscription that had not read its stream yet (it subscribed before the stream existed, or had just followed a hard delete, including across a lost lock) could not tell that batch from the stream's first: it delivered the deleted events, wrote their position over the hard delete's reset, and then ignored the recreated stream's events as already seen, for good, as a restart resumed from that position. Or it never settled, reading the recreated stream again and again. Now such a subscription answers a batch by reading the stream as it is, and delivers only that: one read per batch, only until it has read the stream once. A subscription to `$all` is unchanged. (sparkle-space/sparklespace#9657)

## 0.6.1 (2026-12-03)

An additive change, so the next release is a patch: no public API is removed or renamed, no store schema changes, and every default is as before.

- **A standby takes a released subscription within a second, not after its retry interval.** A persistent subscription delivers only while its instance holds the subscription's advisory lock, and the same subscription on another instance waited the full `subscription_retry_interval` (one minute by default) between attempts, so a subscription whose owner stopped went undelivered for up to that long, once per hand-over in a rolling deploy. Now an instance that unlocks a subscription's lock on its live lock session (its subscriber stops, its subscription is stopped, the subscription holds before an event it cannot read, or the instance's event store stops: its lock process now traps exits and, on a clean shutdown, releases and announces every lock it still holds, within five seconds) announces it with a Postgres `NOTIFY` on `<schema>.subscription_released`, after the unlock, with the lock's key, the subscription's row id, as the payload. Each instance's notifications connection listens on that channel in the same `LISTEN` query as `<schema>.events`, so no connection is added, and wakes its own standby for that subscription, which tries the lock after a wait drawn at random up to 500 ms. The announcement grants nothing: the standby still takes the lock as any attempt does, and one that loses waits the full interval again. A standby in a failure backoff, a held subscription and a delivering one ignore it. A lock lost with its session (a dropped lock connection, a crash) is not announced, nor is one still held once a shutdown has spent its five seconds; a failed `NOTIFY` is logged as a warning and changes nothing else. In each case the standbys wait their interval, as before. (sparkle-space/sparklespace#9037)

### Upgrading from 0.6.0

Nothing is required. A mixed fleet is fine: an instance on 0.6.0 or earlier neither announces nor listens, so a hand-over from it, or to it, waits the retry interval as before. The channel is the store's schema followed by `.subscription_released`, so a schema name longer than 41 bytes makes the channel name too long for `NOTIFY`: the release is then not announced (a warning is logged) and standbys wait their interval.

## 0.6.0 (2026-12-02)

New public API in `Decree.Decision`, and two new fields on `Decree.PersonalFields.RedactedError`, so the next release is a minor. Nothing is removed: a decision on `evolve/2` compiles and answers as before, and no store schema changes.

- **A decision may key its items, and fold with the keys.** A decision that defines `evolve(state, event, matched_keys)` in place of `evolve/2` may give its items a `key:`, as a `Decree.Decision.Rule` does. Each event it folds comes with the keys of its own items that matched it, each once, in item order, the first read's before the follow-up's, and `[]` when only unkeyed items matched: the `matched_keys` a rule gives `execute/2`. A key never reaches the store, the condition, the bounds, the index check, the required tags, the digest comparison or telemetry, and a raise from such a decision's dispatch, which could carry one, is reported redacted (below). A decision on `evolve/2` still refuses a keyed item with `{:error, :invalid_query}`, as 0.4.0 says.
  - A decision defines one of the two as a public function, and `__decision__/0` says which, as `evolve_keys?`. One defining both, or an `evolve/3` with a default argument, which defines both, builds with a warning and folds with `evolve/2`, so its items still refuse `key:`. One defining neither builds with a warning, as it did through the compiler's missing-callback warning before both became optional callbacks, and raises on its first fold. The fold and the warnings go by the module as built, so an `evolve` another `use`'s later `@before_compile` defines counts.
  - A raise from the dispatch of a decision on `evolve/3` reaches logs, telemetry, `after_failure` and the answer as a `Decree.PersonalFields.RedactedError` with a scrubbed stacktrace, whether or not the decision uses `Decree.PersonalFields.Aggregate`, as a rule route's raise does: a key may name an id, and a stack frame's arguments carry the keys. An `{:error, reason}` from its `followup_query/3`, `admit/2` or `decide/2` is reduced by `Decree.PersonalFields.RedactedError.reduce/1` the same way, an atom reason, or a tuple's head, kept and the rest `:redacted`, because a reason can be built from a key the fold put in the state. A decision on `evolve/2` that doesn't use it keeps the exception and the reason, as before.
  - A `replay: true` item may carry a key. A create's fact item and the framework's items carry none. `followup_query/3` still gets its events with no keys, and the items it answers may carry them.
  - The state a dispatch returns, `aggregate_state`, folds each new event with the keys this dispatch's items give it, matched on its type and the tags preparing derived: what a read of the same items would fold once the batch landed.
  - `Decree.Decision.Assertions` takes each given event of such a decision as `{event, keys}` and raises an `ArgumentError` on a bare one, and on `{event, keys}` given to a decision on `evolve/2`. With no items and no prepared tags it folds no new event of such a decision: `returning: :aggregate_state` raises an `ArgumentError`, and `assert_decides/5` answers `:ok`.
- **A `Decree.Decision.Rule` that defines a public `evolve/3` builds with a warning.** A rule never folds: its keys reach the aggregate's `execute/2` in `matched_keys`, and nothing calls the function.
- **`Decree.PersonalFields.RedactedError` keeps a database error's SQLSTATE and class.** A raise redacted on a path that held a decrypted value, such as a handler's `handle/2` on a decrypted event, lost what a caller needs to tell a transient database failure from a deterministic one. The exception gains two fields, `pg_code` and `class`, and keeps nothing else. `pg_code` is a `Postgrex.Error`'s SQLSTATE (`postgres.pg_code`, such as `"57P01"`), kept only when it is five characters, each `0`-`9` or `A`-`Z`, and a code Postgrex knows, and `nil` otherwise and for any other exception; the code's name is not kept. `class` is the error's `Decree.Store.AppendError` class, `:unavailable`, `:retryable` or `:rejected`, read from a code of that shape whether Postgrex knows it or not, so a code a newer server adds classes by its prefix: a `Postgrex.Error` with no SQLSTATE fields and a `DBConnection.ConnectionError` are `:unavailable`, a `Postgrex.Error` whose SQLSTATE fields hold no code of that shape is `:rejected`, and any other exception's is `nil`. `type` is kept only when it is an exception module (it exports `exception/1` and `__struct__/0`), and is `Decree.PersonalFields.RedactedError` otherwise. Only the raised exception is read, not one it holds.
  - `message/1` names the code when there is one: `Postgrex.Error (57P01) raised with a decrypted personal field in hand, details redacted`. `format_reduced/2` shows that message, so decree's own log line for such a raise names the code too. It names a code or a type only when it passes the check `redact/1` applies, so a hand-built one shows neither.
  - `redact/1` of a `Decree.PersonalFields.RedactedError` checks each field again, so one decree built is answered unchanged and a hand-built one keeps only what redaction would give: a `type` that is not an exception module becomes `Decree.PersonalFields.RedactedError`, as before (a module not yet loaded is loaded only by a name of at most 200 ASCII letters, digits, `_` and `.`, since the code loader logs a name it cannot open as a file), and a `pg_code` Postgrex does not know or an invalid `class` is cleared. A raise redacted twice, as a `Decree.Event.Tags` implementation's raise on a declared event is when the command's rescue in an aggregate that uses `Decree.PersonalFields.Aggregate`, or on a rule route, redacts it again, now keeps the original exception's `type`, where its `type` was `Decree.PersonalFields.RedactedError`.
  - `reduce/1`, `module_or_reduce/1` and `scrub_stacktrace/1` answer as before: `reduce/1` of the exception is still its module. A match on `%RedactedError{type: type}` still matches; an equality against a whole `%RedactedError{}` built with `type:` alone no longer holds for a database error. (sparkle-space/sparklespace#9195)

### Upgrading from 0.5.x

Nothing is required. To key a decision's items, replace its `evolve/2` with `evolve/3` and add `key:` to the items whose matches the fold has to tell apart (`Decree.Query.key/2` builds one). Its `Decree.Decision.Assertions` tests then give each event as `{event, keys}`, and check the state a dispatch returns rather than `returning: :aggregate_state`.

## 0.5.0 (2026-12-02)

New public API: query subscriptions, a store migration and a handler option. Nothing is removed and every default is unchanged: an application on 0.4.x that does not opt in runs as before (sparkle-space/sparklespace#9636).

- **Store migration 1.12.0 backfills `event_types`.** It adds the `event_types` row of every `$all` event that has none, as a store migrated from a schema older than 1.5.0 holds: 1.5.0 created the table without a backfill. It only inserts, changes no schema and can run again, so a pod of the previous release lives with it. Run `mix decree.store.migrate` (or `Decree.Store.Tasks.Migrate.exec/2` from a release) before any instance uses a query subscription: a query subscription finds events by their rows, and an event without one is never read by it. Every append since 1.5.0 writes the row, so this holds as long as every application appending to the store runs decree 0.1.0 or later. A new store records 1.12.0.
- **A `$all` subscription takes `query:`.** `subscribe_to_all_streams/3` (and `subscribe_to_stream/4` on `$all`) takes `query:`, a list of stored event type strings, and its catch-up reads only the events of those types, in one statement that also reads `$all`'s head and the first position of every other stored type. The subscription is the `$all` subscription of its name, with the same lock and positions, so a subscriber moves between `:all` and a query with no reset. Its checkpoint still reaches the head over events of types it does not read. `query:` anywhere else, or not a list of strings, is `{:error, :invalid_query}`.
- **A query subscription still holds before an unknown type, and no longer holds on a corrupt event it does not read.** It holds before the first event of a type its serializer does not know, whether its query names the type or not, as every subscription does. It never reads an event of a known type outside its query, so a corrupt event of such a type holds only the subscriptions that read its type. `c:Decree.Store.subscribe_to_stream/4` ("Query subscriptions") and `Decree.Store.UnknownEventTypeError` say so.
- **`Decree.EventStore.subscribe_to/6` takes `{:query, items}`.** The items are types-only, `Decree.Query.types/1` items or keyword lists or maps with only `:types`; anything else is `{:error, :invalid_query}`. Beside their types the subscription reads the stored type of every `Decree.Event.Upcaster` implementation's struct, listed from the consolidated protocol, since an upcaster can turn an event into another struct. When the protocol is not consolidated it reads every event and logs a warning. A query needs the default `Decree.Serialization.ModuleNameTypeProvider`; under another type provider it is `{:error, :unsupported_type_provider}`. `delete_subscription/3` takes the same source.
- **A handler answers `__handled_types__/0` and can subscribe to it.** Every `Decree.Event.Handler` answers `{:closed, modules}` or `{:open, kinds}`, reduced at compile time from its `handle/2` heads (the moduledoc's "Handled types"). `subscribe_to: :handled_types` subscribes the handler to a query of those modules. On `use`, a handler whose heads are open, a `handle_batch/1` handler, or one whose heads name no event is a `CompileError` naming the module and the head's line; passed at start, an `ArgumentError`. The default stays `subscribe_to: :all`.
- **`:subscription_opts` is documented** in the handler's option list.

### Upgrading from 0.4.x

Move to the new version and run the store migration (`mix decree.store.migrate`, or `Decree.Store.Tasks.Migrate.exec/2` from a release) before rolling pods that use a query subscription; with none, the migration can run at any time. To adopt, give a handler whose heads name its events `subscribe_to: :handled_types`; it keeps its subscription and position. A release consolidates protocols, as Mix does by default; with `consolidate_protocols: false` a query subscription reads every event, as `:all` does.

## 0.4.0 (2026-12-01)

New public API in `Decree.Query`, so this is a minor release. Nothing is removed or changed: an application on 0.3.x compiles and runs as before, and no store schema changes.

- **`Decree.Query` builds query items.** A rule's or a decision's items can be built from event modules and finished tags, in place of keyword lists of type strings: `types([MyApp.AccountRegistered]) |> probe(tag)`. Each step answers the keyword-list item written by hand, so `Decree.Decision.Rule`, `Decree.Decision`, `Decree.Store.Query` and a condition take it unchanged, with the same bounds and refusals.
  - `types/1` names each module as the configured type provider does, the name the event is stored under, and raises an `ArgumentError` for a module that is not loaded or defines no struct. A misspelt type written by hand matched nothing and failed no test.
  - `probe/2` names the item's first tag, the one the index searches, and `tags/2` adds the tags checked per hit after it. The probe was the first tag by position, with nothing to show it was chosen. The builder takes any finished tag, and refuses no tag family: `user:<uuid>` is in the `entity` family and is as narrow a probe as there is.
  - `key/2` and `replay/1` pass a rule's `key:` and a decision's `replay: true` through. A rule still refuses a `replay: true` item, and a decision a keyed one.
  - A derivation that answers several tags, such as digests under a rotating key, builds one item per tag with a `for`.
- **The README's rule builds its item with `Decree.Query`,** from the tag the event's own derivation makes, `MyApp.AccountRegistered.handle_tag/1`.

### Upgrading from 0.3.x

Move to `~> 0.4.0`; nothing else is required. Items written by hand, as keyword lists or maps, stay accepted everywhere. To adopt the builder, `import Decree.Query` in a rule or a decision and replace each item: `[types: ["Elixir.MyApp.Event"], tags: [first | rest], key: key]` becomes `types([MyApp.Event]) |> probe(first) |> tags(rest) |> key(key)`, which builds the same item: the type is the name your configured type provider gives the module, which is `"Elixir.MyApp.Event"` under the default one. Build items in `query/2` and `followup_query/3`; `create:` on `use Decree.Decision`, read at compile time, keeps its items written by hand. Take the probe from the derivation your event's `Decree.Event.Tags` implementation uses, not from a kind and a value put together in the query. A test that calls your `query/2` now fails on a module that names no event.

## 0.3.0 (2026-11-23)

Postgrex 0.23 replaces 0.22, so this is a minor release.

- **decree requires Postgrex 0.23.** The requirement moves from `~> 0.22.4` to `~> 0.23.0`, the one series CI runs decree's suite on. The store still listens on its own connection, `Decree.Store.Notifications.Connection`: 0.23.0 fixed the notification lost during the idle ping, but its `Postgrex.Notifications` still reports a refused `LISTEN` as a success and waits for a `LISTEN` with no timeout (`UPSTREAM.md`, Departures).

### Upgrading from 0.2.x

Move Postgrex to 0.23 with decree: `mix deps.update decree postgrex`. A project that pins Postgrex itself widens that pin to `~> 0.23.0`. Nothing else changes: no decree API and no store schema.

## 0.2.1 (2026-11-23)

- **A subscriber no longer inherits a stopping subscription's exit.** A connect to a running subscription (`concurrency_limit:` set) that reached it while it stopped, after its last subscriber went down, exited with that subscriber's reason, so an event handler restarted under its old subscription stopped with the old handler's reason and restarted once more. The subscribe now starts over once that subscription is dead, and meets a new one.
- **`Decree.Application`'s `dispatch/2` example compiles as written.** It names `MyApp.App` and the README's `MyApp.RegisterAccount`, in place of upstream's `BankApp` and `%OpenAccount{}`, and a test now runs it.

## 0.2.0 (2026-11-20)

New public API in `Decree.Store.TagIndex` and `Decree.Decision.Index`, so this is a minor release. Nothing is removed or changed: an application on 0.1.x compiles and runs as before, and no store schema changes.

- **The tag-index fold is public, and shared.** `Decree.Store.TagIndex.fold/1` is the fold every decision and rule dispatch runs over the facts, moved out of decree's internals. An application's release check now reads the facts exactly as a dispatch does, where a copied fold could disagree: one application's copy answered `:verified` on a fact naming one family both ways, where every dispatch refuses.
- **`states/2` and `missing/2`.** `states/2` reads every fact on a store and folds it: `{:ok, %{{family, key} => :enabled | :disabled}}`, or `{:error, :unattributable_tag_index_fact}` for a fact whose state tags the read leaves out, which a dispatch refuses too. `missing/2` answers the requirements, `family` or `{family, key}`, that are not enabled.
- **`bootstrap/3`, the release step.** On an empty store it calls your `enable` once with the families you list and answers `:enabled` once they read as enabled. On a store with history it never calls `enable`: it answers `:verified`, or `{:error, {:tag_index_not_enabled, missing}}` for a family that is missing. It refuses an empty, repeated or malformed list with `{:error, :invalid_tag_index_requirements}` before it reads anything. Its answer covers the families you list, not every family your rules read; `enable` must make one atomic append; and no other writer may run until it answers. `bootstrap/4` takes the store's `name:` too.
- **The README's minimal application uses it.** Its ledger enables every family in one fact (`MyApp.EnableTagIndexes`), a resend answers `{:error, :duplicate_command}` and appends nothing, and its release step is one `bootstrap/3` call. The README's ledger enabled one family per fact and had no duplicate clause, so a resend appended a second fact.
- **`Decree.Decision.Index.requirements/3` is public.** It answers the families and keys a rule's or a decision's items require, in `bootstrap/3`'s grammar: `command` first for a dispatch that reads a command item, then each family once, a keyless one bare and a digest one as `{family, key}`. An application's test can now check its rules against the list its release step gives `bootstrap/3`, with no store, where before a rule reading a family the list left out was found only when its dispatch refused. The README's "Testing your application" has that test, and its ledger names the list once, `MyApp.TagIndexLedger.families/0`, which the release step and the test both read.
- **The README's Status names the series, "(version 0.1.x)".** It said "version 0.1.0" at 0.1.2. A minor or major release now moves it, the README's install requirement, this file's `~> X.Y.0` and SECURITY.md's supported series with the version (`scripts/release.exs bump`), so a release PR passes CI as generated.

### Upgrading from 0.1.x

Move to `~> 0.2.0`; nothing else is required. To adopt the check, replace your own empty-store check, enable and history check with one `bootstrap/3` call, as the README's [minimal application](README.md#a-minimal-application) does in its release step. Keep your own fact, command and ledger: decree still ships none. Your `enable` must enable every family in one append, as one command whose events land in one batch. Delete any fold of the facts you copied; `states/2` and `missing/2` replace it. On a store with history, a step that did nothing there before now checks the families you list and fails on a missing one, so list only the families your store has enabled, or repair the missing one first ("The lifecycle" in `Decree.Store.TagIndex`). To catch a rule that reads a family your list leaves out, add a test like the README's, with `Decree.Decision.Index.requirements/3`.

## 0.1.2 (2026-11-20)

Documentation and tests only: no API, behaviour or store schema change.

- **The examples name the decree application `MyApp.App`.** `Decree.Application`, `Decree.Aggregates.Aggregate`, `Decree.Event.Handler` and `Decree.PersonalFields.KeySource` called it `MyApp.Application`, the name of your OTP application module. Their module and config examples now compile as written.
- **The `project/2` and `project/3` examples run as written.** `Decree.Projections.Ecto` shows each as a complete projector on the moduledoc's read model, in place of a fragment that was not valid Elixir.
- **`Decree.Event.Handler`'s moduledoc examples compile as written.** They name the decree application `MyApp.App` and the README's `MyApp.AccountRegistered` event, in place of upstream placeholders such as `ExampleApp` and `%AnEvent{..}`. Three of them were a `CompileError` in decree: the stateful and the concurrent handler now name their event in `handle/2`'s head, and the batching handler declares `personal_fields: :opaque`, which a `handle_batch/1` handler needs.
- **`Decree.Event.Handler`'s callback examples compile as written too.** The `after_start/1`, `init/1` and `error/3` examples, and the `child_spec/1` example every handler's docs carry, name `MyApp.ExampleHandler`, `MyApp.App` and `MyApp.AccountRegistered`. The `init/1` example sets the handler's application to the name a tenant's application was started under, as "Dynamic application" does, in place of a module per tenant. The moduledoc now says state can be updated from `handle_batch/1`, where it said `handle_batch/2`.
- **Testing your application.** The README says what to use in place of test helpers, which decree does not ship: a test store on Postgres, dropped, created and initialised in your `test` alias, and each test's own streams.
- **decree's own test build fails on a warning.** Its test files compiled with 10 warnings on Elixir 1.20; they compile with none, and a warning in decree's own code now fails `mix test`. A build of decree as your dependency is unchanged.

## 0.1.1 (2026-11-20)

Documentation only: no API, behaviour or store schema change.

- **The `projection_versions` table.** `Decree.Projections.Ecto` now says that decree ships no migration for it, and gives one: the table a projector records its last projected event in, created in your repo's database before any projector starts. With `schema_prefix:`, each schema needs the table.
- **The projector example runs as written.** It is a complete projector for the README's minimal application, with its Ecto repo and config, its read model, its migration and the OTP application that starts it. It names the decree application `MyApp.App`, apart from the OTP application module `MyApp.Application`.
- **Check for an empty store before enabling the tag index.** The README and `Decree.Store.TagIndex` ("The lifecycle") give the call, `MyApp.EventStore.stream_info(:all)`, whose `stream_version` is 0 on an empty store, and say why it matters: decree accepts an enable on a store with history, and that enable vouches for tag rows nothing has checked.

## 0.1.0

The first release on Hex. decree is pre-1.0 and has one production user, sparkle.space.

### What is in it

- **The store** (`Decree.Store`): a Postgres event store. Streams, append with expected version, snapshots, persistent and transient subscriptions, schemas (stream prefixes), tags on events, queries over tags and types, and the conditional append. The Mix tasks `decree.store.create`, `decree.store.init`, `decree.store.drop`, `decree.store.migrate` and `decree.store.migrations`.
- **The framework** (`Decree`): applications, command routing and dispatch, aggregates and snapshots, decision rules (`Decree.Decision.Rule`), decisions that own their streams (`Decree.Decision`), event handlers, middleware, upcasting, personal fields with per-subject keys, telemetry, Ecto read-model projections (`Decree.Projections.Ecto`), and the Mix task `decree.verify.eventless`.

### What is proven, and what is not

sparkle.space runs these in production: the store and its migrations, aggregates and snapshots, the command router and middleware, event handlers, Ecto projections, upcasting, personal fields, and decision rules on an aggregate's own stream (`Decree.Decision.Rule`).

These are built and tested, and no production application uses them yet:

- decisions that own their streams (`Decree.Decision`);
- the multi-stream conditional append (`append_to_streams`);
- the command window (`Decree.Aggregate`, "Command window");
- `mix decree.verify.eventless`.

### Changed from earlier commits

For an application that pinned a decree commit before this release:

- **The tag index's named families are the application's.** `Decree.Store.TagIndex.named_families/0` is now `command`, `command_kind` and `correlation`, then the kinds in `config :decree, :tag_index_named_families`. It used to name four more kinds, `tenant_slug`, `plan_slug`, `email` and `oauth_uid`. An application whose decisions rely on those as families of their own keeps them with one config line:

  ```elixir
  config :decree, :tag_index_named_families, ["tenant_slug", "plan_slug", "email", "oauth_uid"]
  ```

  Without that line, a tag of one of those kinds falls into the `entity` family, and a decision requires `entity`'s fact in place of the kind's own. Where `entity` is not enabled, the decision refuses with `{:error, :tag_index_not_enabled}`. Where it is enabled, the decision goes on, and a later disable of the kind's own family no longer stops it, with no error.

- **`consistency:` is removed.** decree is eventually consistent: a dispatch returns once its events are written, and an event handler catches up on its own, so the command path never waits on a handler's health. `Decree.Middleware.ConsistencyGuarantee` is gone from the default middleware, with the framework's subscription registry that tracked handler acks, `%Decree.Middleware.Pipeline{}`'s `consistency` field and the `{:error, :consistency_timeout}` answer. Every door that took the option now refuses it, whatever its value, with an `ArgumentError`:

  - at build: the `consistency:` option on `use Decree.Event.Handler` (and `use Decree.Projections.Ecto`), on a `dispatch` or `decide` route, and in `default_dispatch_opts:` on `use Decree.Application` or `use Decree.Commands.CompositeRouter`, and `default_consistency:` on `use Decree.Commands.Router`;
  - at run time: `consistency:` given to `dispatch/2`, or to an event handler's `start_link/1` or returned from its `init/1`;
  - at start: `config :decree, :default_consistency` or `:dispatch_consistency_timeout`.

  To upgrade, delete the option and the config keys. A caller that needs its own write back reads it from the dispatch's answer (`returning:`), and a view that needs a handler's result is pushed it from the handler's event.

- **The application's `pubsub:` option is removed.** Nothing in decree published on it once `consistency:` went. `Decree.PubSub`, its `Adapter` behaviour, `Decree.PubSub.LocalPubSub` and `Decree.PubSub.PhoenixPubSub` are gone, with the pub-sub child an application started and the optional `phoenix_pubsub` dependency. The store's `Decree.Store.PubSub` is unchanged. `pubsub:`, whatever its value, now raises an `ArgumentError`:

  - at build: on `use Decree.Application`, or in the application's config (`config :my_app, MyApp.App, pubsub: ...`);
  - at start: given to the application's `start_link/1`, or returned from its `init/1`.

  To upgrade, delete the option. An application that broadcasts its own messages starts its own `Phoenix.PubSub` and depends on `phoenix_pubsub` itself.

- **Elixir 1.20 or later.** `mix.exs` required `~> 1.18`; it now requires `~> 1.20`, the version CI tests.

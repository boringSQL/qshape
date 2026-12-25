# Query tagging

`qshape` harvests structured comments ("tags") out of raw SQL before
normalization throws comments away. Tags annotate clusters in
`clusters.json` so downstream tools (regresql, dryrun, the boringSQL
Query Store Compliance Pack) can answer *which call site emitted this
shape*.

## Supported formats (autodetected per statement)

Detection order: header → sqlcommenter → marginalia → bare-comment.
Extraction preserves distinct keys from all formats on the same
statement; for the same key, precedence is
`header > sqlcommenter > marginalia > bare`. Conflicting values for
the same key within one format are omitted and recorded under
`tag_conflicts` rather than silently picking one.

### 1. Custom header (sqlc / boringSQL-queries)

```sql
-- name: get-user-by-email
-- description: Retrieve user by email efficiently
-- max-cost: 100
SELECT * FROM users WHERE email = $1;
```

sqlc variant — the `:one|:many|:exec|:execrows|:execresult|:batchexec|
:batchmany|:batchone|:copyfrom` suffix is stripped and stored
separately as `cardinality`:

```sql
-- name: GetUserByID :one
SELECT * FROM users WHERE id = $1;
```

### 2. sqlcommenter (W3C / OpenTelemetry / Datadog / NewRelic)

```sql
SELECT * FROM users WHERE id = $1
/*controller='OrdersController',action='show',traceparent='00-abc...'*/
```

Trailing block, comma-separated `key='url-encoded'`, single-quote
mandatory. `\'` escape supported. URL-decoded via stdlib
`net/url.QueryUnescape` (the only format that is URL-decoded; header,
marginalia, and bare values keep `+` and `%` literally).

After decoding, any tag whose value contains a control character
(`< 0x20`, `0x7f`) is rejected in every class — including reserved
metadata and owners — dropped from output, and counted in
`dynamic_tag_keys`. A control character in a tag key drops the whole
tag without tracking it. This blocks newline/header injection such as
`%0A-- name: evil`.

### 3. Marginalia (Rails ActiveRecord, Phoenix Ecto)

```sql
/*application:billing,controller:orders,action:show*/ SELECT * FROM users WHERE id = $1
```

SOL or EOL block. Both `k:v` and `k=v` accepted. No quoting.

### 4. Bare comment (Hibernate, dbt, PostgREST, hand-written)

```sql
/* select u from User u where u.id = ?1 */ select user0_.id from users user0_ where user0_.id = $1
```

Free-form `/* … */` or `--`-block with no `:` / `=` / `,` separators.
The body can be sanitized with `SanitizeName`, but bare comments never
populate `regresql_meta.name`; only explicit `-- name:` header metadata
sets a query name. `/*+ ... */` optimizer hint comments are ignored.

## Default tag classification policy

### Stable allowlist (→ `owners`)

`application`, `controller`, `action`, `route`, `framework`, `job`,
`db_driver`, `release`, `environment`.

### Reserved (→ `regresql_meta`)

`name`, `description`, `max-cost`, `required-nodes`, `timeout`,
`cardinality`.

### Denylist (→ counted in `dynamic_tag_keys`, values dropped)

`traceparent`, `tracestate`, `trace_id`, `span_id`, `request_id`,
`tenant_id`, `user_id`, `session_id`.

### Vendor normalization (applied before classification)

| Incoming key | Canonical key |
|---|---|
| `dd.service`, `nr.application`, `otel.service.name` | `application` |
| `dd.env`, `otel.deployment.environment` | `environment` |
| `dd.version`, `otel.service.version` | `release` |
| `dd.trace_id`, `nr.trace_id`, `otel.trace_id` | `trace_id` |

### Content firewall

Any control character (`< 0x20`, `0x7f`) in a value is rejected in
every class, including `regresql_meta`, and counted in
`dynamic_tag_keys`; control characters in a tag key drop the tag.

Even on allowlisted owner keys, values matching any of the below are
dropped and counted in `dynamic_tag_keys` instead:

- email shape (`x@y.z`)
- 3-part JWT shape (`xxx.yyy.zzz`)
- long base64 (≥ 64 chars, no dots)
- `> 256` chars

## `--tag-policy-file` override

`qshape capture --tag-policy-file path.json` (during extraction),
`qshape tags --tag-policy-file path.json` (re-classify an existing
`clusters.json` in memory), or
`qshape extract-tags --tag-policy-file path.json` accept a JSON file:

```json
{
  "stable": ["application", "controller", "team"],
  "deny":   ["traceparent", "request_id"],
  "reserved": ["name", "description"],
  "vendor_map": {
    "dd.service": "application"
  },
  "cardinality_promote_threshold": 50
}
```

`stable`, `reserved`, and `vendor_map` replace their defaults when
present. `deny` merges additively: user entries extend the built-in
denylist rather than wiping it, so privacy keys such as `user_id`
stay denied. Denied keys cannot be promoted via `stable`; they remain
denied even if also listed there.

The deprecated `--policy-file` spelling remains as a hidden alias for
one release and prints a warning on stderr only.

## Tier matrix

| Tier | Source | Setup | Tag fidelity | Owner |
|---|---|---|---|---|
| **1** | `pg_stat_statements` only | none | aggregated across all cluster members | **qshape** *(this repo)* |
| **2** | + per-execution observed plans | `auto_explain.log_format=json` | per-execution, full | dryrun `ingest-auto-explain` |
| **3** | + harvester extension | install `pg_boringsql_harvester` | per-execution, structural | boringSQL Query Store Phase I |

`qshape` only ships Tier 1.

## Library API contract

### Go consumer surface — `github.com/boringsql/qshape/tags`

Stable:

```go
type Format int
type Tag struct { Key, Value string; Format Format }
type DynamicKeyObservation struct { Key string; ValueCardinalitySeen int }
type ClassifiedTags struct {
    Owners, RegresqlMeta map[string]string
    DynamicKeys []DynamicKeyObservation
    TagConflicts []string
}
type ClassificationPolicy struct { /* exported fields */ }

func Extract(rawSQL string) []Tag
func DetectFormat(rawSQL string) (Format, bool)
func Classify(tags []Tag, p *ClassificationPolicy) ClassifiedTags
func ClassifyMany(rawSQLs []string, p *ClassificationPolicy) ClassifiedTags
func DefaultClassificationPolicy() *ClassificationPolicy
func SanitizeName(s string) string
```

Deprecated aliases kept for one minor release: `Policy` and
`DefaultPolicy`.

Unstable: internal parser helpers, regex variables, all unexported
identifiers.

### Cross-language consumer surface — `clusters.json` fields

Stable wire format (additive under `schema_version: "2"`):

- `clusters[].owners: map[string]string`
- `clusters[].regresql_meta: map[string]string`
- `clusters[].dynamic_tag_keys: [{key, value_cardinality_seen}]`
  (`value_cardinality_seen` is the number of distinct observed values,
  capped by the bounded tracker — never occurrence count. Captures
  written before v0.7 could contain occurrence counts in this field
  under the same schema; treat stored values as advisory and
  re-classify when exact distinct cardinality matters.)
- `clusters[].tag_conflicts: [string]` (sorted keys whose observed
  values conflict and were therefore omitted)
- `observed_application_names: [string]` (top-level)

All fields are `omitempty`; old documents missing them deserialize
cleanly; new documents missing them deserialize cleanly.

## Caveats

`pg_stat_statements` stores the SQL string of the **first call** that
created each bucket. Subsequent calls bump `calls` / timing but never
rewrite the stored query. Tier 1 aggregates the tags present on every
cluster member deterministically: a single distinct value wins, while
multiple values are omitted and listed in `tag_conflicts`. It no
longer picks tags from `Members[0]` alone.

For workloads dominated by a single call site per shape, the label is
useful. For mixed workloads the conflicts are surfaced rather than
hidden. Use Tier 2 (`auto_explain.log_format=json` → dryrun
`ingest-auto-explain`) or Tier 3 (`pg_boringsql_harvester`) for full
per-execution fidelity.

## Promote-from-dynamic workflow

When a non-denied key is dual-nature (e.g. `team` — high-cardinality
for B2C SaaS, low-cardinality for enterprise B2B), surface it with:

```
qshape tags --in clusters.json --show-promotable
```

Lists non-denied dynamic keys whose workload-wide distinct cardinality
is at or below the policy threshold (default 100), ordered by total
call count touched. Built-in and configured denylist keys are never
listed and cannot be promoted via `stable`. Opt in a non-denied key by
adding it to `stable` in a `--tag-policy-file`:

```json
{ "stable": ["application", "controller", "team"] }
```

Re-run `qshape tags --in clusters.json --tag-policy-file my-policy.json`
to re-classify in memory, or re-run `qshape capture --tag-policy-file …`
at extraction time.

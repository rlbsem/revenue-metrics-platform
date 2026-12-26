# Commercial model decisions

The project starts with economic events, not an event-processing framework. Sales commitments, invoice lines, cash allocations and recurring-contract balances have different grains and time semantics. No single raw join can safely make them one measure.

## Model graph

Two staging models select current CRM event revisions and calculate eligible annual contract fees. Two dimensions describe account history and reporting dates. Five facts preserve opportunities by day, signed bookings, invoice/credit lines, payment allocations and subscription balances. Six marts provide pipeline, independently aggregated flows, ARR, cohorts, six metric rows and the discrepancy bridge: fifteen models total.

All model grain descriptions are in [dbt schema documentation](../dbt/models/schema.yml). The generated manifest summary is [lineage evidence](evidence/dbt-lineage.json).

## History and incremental processing

Account history is an input contract of complete SCD2 intervals; dbt does not pretend to recover old ownership from current records. Tests reject overlapping intervals and facts without an applicable account. Financial events use account attributes at event date; pipeline/ARR use snapshot date; cohorts use creation date. Current-owner aggregation is deliberately not offered as an interchangeable historical dimension.

CRM events have stable event IDs and monotonically increasing received batch sequences. The staging view selects the latest received revision for each event before applying effective dates. The incremental opportunity fact replaces the full affected opportunity history, including removal of obsolete day keys when an effective date moves forward. Downstream marts rebuild. This is single-writer, complete-source-history processing; it does not support arbitrary source deletion, concurrent ingestion, or a report-window change without a full refresh.

The late fixture was received after the initial quarter review and backdates O2's creation/open amount. It restates February 4 pipeline from $12,000 to $21,000 without changing quarter-end pipeline. Release source fingerprints distinguish the two received histories. This is not a general bitemporal query engine.

## Shared metrics and consumers

`mart_metric_values` implements fixed SQL metrics over independently aggregated models. Region rollups sum eligible win counts and denominators, not subgroup percentages. Balances are selected at period end, never summed over dates. [The catalog](../metrics/catalog.json) documents definitions but does not execute expressions. MetricFlow is intentionally omitted: the bounded SQL model already supplies the required shared layer without a new framework or an unvalidated service claim.

The app and analyst exporter share a reader of immutable validated model results. A content-derived release ID binds source fingerprint, model fingerprint, definitions, period, metrics, bridge and coverage. An expected-release argument detects stale consumer requests; content tampering fails integrity checks. Publication uses an atomic local pointer only after dbt and profile-specific validation pass (independent exact fixture expectations or enterprise source/economic checks). The prior release stays readable on a transformation or quality failure.

This is a small release boundary supporting commercial consumption. It is not a general orchestration or control-plane product. There is no claim of signed artifacts, multi-writer coordination, adversarial filesystem defense or a production serving SLA.

## Warehouse boundary

DuckDB runs the local model graph. Snowflake uses the same SQL with a small adapter-specific date-add macro. Its verifier prepares baseline, native incremental repair and an independent full-build schema, comparing all 15 complete-row multisets before promotion. A stable consumer view exposes the transactionally published payload. The reader requires a separate user/key with no stronger role grants; negative probes cover raw reads, release writes and role switching. Publication fault probes and the source-coverage quality gate were executed against the native Snowflake fixture: rollback, preservation of the previous release after a failed gate, restored coverage and idempotent promotion passed. [Executed fixture evidence](evidence/snowflake/fixture/README.md) and [execution and approval boundaries](snowflake.md).

Native Snowflake fixture execution, model equivalence and restricted-consumer RBAC checks were verified on October 14, 2026; enterprise and stress workloads have **not** been executed on Snowflake, and exact Snowflake billed credits are unavailable.

An additive **native BigQuery scale acceptance lane** (`bigquery_dbt/`, `infra/bigquery-acceptance/`, `scripts/*bigquery*.py`) subsequently executed the same 15-model graph, 30 dbt tests, and synthetic USD metric contract natively on Google Cloud BigQuery (`us-central1`, Free Trial credits) across all three profiles—**Fixture (`g3fix03`)**, **Enterprise (`g4ent02`, 12.47M `fct_opportunity_daily` rows)**, and **Stress (`g4str02`, 37.38M `fct_opportunity_daily` rows)**—with strict zero-tolerance exact-cent DuckDB oracle parity, 15-model Arm A/Arm B multiset parity, uncached partition/clustering pruning measurements, Authorized View + Row-Level Security enforcement (4 positive / 14 negative probes), full provider job telemetry reconciliation, and independently verified zero-residual 404 teardown. No production-capacity SLA is claimed from synthetic test runs. See [BigQuery architecture & controls](bigquery.md) and [consolidated BigQuery evidence](evidence/bigquery/README.md).

## Enterprise execution without a new architecture

The same fifteen dbt models serve all profiles. The daily opportunity model derives non-overlapping effective-date intervals before expanding to reporting days. This avoids sorting a joined row for every historical event on every later day; event-ID tie breaking and full affected-history replacement are preserved. Local loading uses DuckDB bulk CSV COPY rather than Python row-by-row inserts.

Generated sources include one account descriptor per account (segment and initial sales team) and one offering/opportunity descriptor per contract. These descriptive sidecars support a bounded subscription-portfolio breakdown; historical ownership remains exclusively in the SCD2 dimension. They are not a new metric layer. The six governed commercial cards retain the catalog's region dimension.

The enterprise publication contains all metric/cohort rows, coverage, portfolio aggregates and a deterministic 20-account high-variance sample across three customer segments. It hashes sorted source rows in bounded batches instead of embedding the raw dataset. Complete facts and account bridges remain in the local warehouse. Dataset manifests contain source file hashes, configuration and row counts, with no absolute paths. See [profile economics](profiles.md).

## Established-company source timeline

Acquisition history, annual service terms and fee-effective intervals are separate source concepts. Generated amendments supply adjacent contract fee segments to the existing subscription models; no dbt model or metric definition changed. Older installed contracts contribute period-end ARR regardless of Q1 bookings. The same quarterly flow marts handle current invoices and collections on selected opening invoices.

Generated `commercial_events` and `booking_attributes` provide auditable authority for booking components. Source checks run during both local and Snowflake loading: signed totals reconcile to components, booking authority is won rather than lost, invoice charges match effective contract fees, and contract intervals do not overlap. Cancellation authority is the prior won agreement being reversed. These source descriptors support the existing model graph; they do not introduce another orchestration or metric framework.

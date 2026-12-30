# Revenue Metrics Platform

**Marketing sees pipeline. Sales sees bookings. Finance sees invoices and cash. Why don't the numbers agree?**

**Business impact and professional application:** I've delivered consolidated revenue intelligence and reconciliation infrastructure for **private equity sponsors and enterprise operating teams**. Instead of manually stitching together separate CRM, operating and accounting reports, executives can trace what was sold, fulfilled, invoiced and collected, identify variance drivers and investigate discrepancies against authoritative source records. That strengthens portfolio reporting, acquisition integration and financial decision-making. This public Python/SQL/dbt implementation demonstrates the governed metrics and reconciliation controls with synthetic data.

The platform reconciles pipeline, bookings, invoicing, cash and ARR through dimensional models and six governed metrics. Its synthetic B2B SaaS scenario has approximately **USD $755M in period-end ARR**. All financial amounts are fictional US dollars, not currency conversions. A smaller hand-authored fixture supplies exact edge cases for independent testing.

Local DuckDB/dbt builds and the Streamlit application run on synthetic data. **Historical native Snowflake acceptance** passed three fixture builds, each with 15 models and 30 tests, including incremental/full-refresh parity, restricted reads and safe publication; the [Snowflake evidence](docs/evidence/snowflake/fixture/README.md) contains 461 query IDs (Snowflake enterprise/stress workloads and final billed credits were not measured). **Additive native BigQuery scale acceptance** subsequently passed across all three synthetic profiles—**Fixture (`g3fix03`)**, **Enterprise (`g4ent02`, 12.47M fact rows)**, and **Stress (`g4str02`, 37.38M fact rows)**—with exact-cent financial parity, partition/clustering pruning measurements, Authorized View + Row-Level Security verification, complete provider job telemetry, and verified zero-residual teardown under **CA$4.17** cumulative conservative ledger exposure (`182.73 GB` confirmed provider billed bytes / **CA$1.51** pre-Free-Tier list-price equivalent; actual invoiced charges are not reported). See [consolidated BigQuery evidence](docs/evidence/bigquery/README.md).

![Enterprise-wide synthetic USD quarterly bookings, invoice and cash variance bridge](docs/images/enterprise-flow-bridge.svg)

*Validated synthetic Q1 2026 USD enterprise flow comparison. Installed ARR is a period-end measure; bookings, invoices and cash are period flows.*

## See the commercial review

![Modernized Board-Grade Commercial Finance Workspace (Streamlit)](docs/evidence/console-redesign/after-review-1440.png)

*Fresh presentation capture of the modernized light-first commercial finance review app running live against a local validated DuckDB fixture release ([before/after gallery & provenance](docs/evidence/console-redesign/README.md)). All historical DuckDB, Snowflake, performance and BigQuery acceptance artifacts remain preserved byte-for-byte.*

Read the [generated review and account-level discrepancy bridge](docs/evidence/commercial-review.md), inspect the [analyst export](docs/evidence/analyst-export.csv), or run the business app below. Both consumers use the same validated rows from `mart_metric_values`; the app contains no separate metric formulas.

[View the regenerated account discrepancy bridge](docs/images/account-discrepancy-bridge.jpg) for 12 high-variance synthetic USD examples from Enterprise, Mid-market and SMB. The published release retains a deterministic 20-account sample and the complete bridge remains available in the local warehouse. These quarterly flow gaps are not accounts-receivable balances.

The established enterprise Q1 review produces **$197.46M in net bookings, $189.42M net invoiced and $174.61M allocated cash**. Period-end installed ARR is $754.39M; open pipeline is $222.34M. The mature 30-day current-quarter cohort win rate is 18.67%.

**Installed ARR ≠ quarterly bookings ≠ quarterly invoicing ≠ quarterly cash.** Customers acquired over 2020–2025 continue to contribute ARR. Only signed Q1 new business, renewals, expansions, upgrades, contractions and cancellations enter Q1 bookings. Billing continues for existing contracts; some collections settle opening invoices.

| Generated enterprise profile | Actual value |
|---|---:|
| Customer accounts | 60,000 |
| Opportunities, including retained acquisition/renewal history | 195,927 |
| Active core subscriptions at March 31 | 60,000 |
| Booking/amendment components | 345,504 |
| Signed Q1 commercial events behind those components | 28,792 |
| Invoice/credit lines, including supporting opening invoices | 775,133 |
| Payment allocations, including retained historical allocations | 329,053 |
| Period-end ARR | $754,389,953.40 |

33,834 active accounts have no Q1 booking. [Generated scale summary](docs/evidence/scale-summary.json) and [acquisition/renewal timeline](docs/evidence/business-timeline.json). Each signed event has twelve service-period commitment components; these are not twelve separately won deals. ARR emerges from dated contracts and explicit fees. Runtime-generated source rows stay outside GitHub and the delivery ZIP.

## Architecture

```mermaid
%%{init: {"theme":"base","themeVariables":{"background":"#10101D","primaryColor":"#2A2A3D","primaryTextColor":"#F0F0FF","primaryBorderColor":"#7C7CAF","lineColor":"#B8B8FF","textColor":"#F0F0FF","secondaryColor":"#181825","tertiaryColor":"#2E2E45","fontFamily":"IBM Plex Sans, Arial, sans-serif","fontSize":"15px","edgeLabelBackground":"#10101D"}}}%%
flowchart LR
    F1[Exact hand-authored fixture] --> B[Raw tables]
    F2[Seeded enterprise sources - default] --> B
    F3[Optional stress sources] --> B
    B --> C[dbt staging and dimensions]
    C --> D[Grain-specific commercial facts]
    D --> E[Shared marts and metric rows]
    E --> F[dbt tests and independent expected cases]
    F --> G[Validated commercial review]
    G --> H[Streamlit business review]
    G --> I[Analyst CSV export]

    classDef input fill:#181825,stroke:#7C7CAF,color:#F0F0FF,stroke-width:1.6px;
    classDef foundation fill:#24243A,stroke:#7C7CAF,color:#F0F0FF,stroke-width:1.7px;
    classDef process fill:#2A2A3D,stroke:#B8B8FF,color:#F0F0FF,stroke-width:1.7px;
    classDef control fill:#2E2E45,stroke:#E3BC7F,color:#F0F0FF,stroke-width:2px;
    classDef output fill:#2E2E45,stroke:#81C5B0,color:#F0F0FF,stroke-width:2px;

    class F1,F2,F3 input;
    class B foundation;
    class C,D,E process;
    class F,G control;
    class H,I output;
```

The local target uses DuckDB. The historical Snowflake path loads the same sources, executes the same model graph and profile-appropriate validation, then verifies a read-only warehouse consumer and role denials. The additive native BigQuery lane (`bigquery_dbt/`, `infra/bigquery-acceptance/`) executes the same 15-model graph and 30 dbt tests natively across Fixture, Enterprise, and Stress profiles with exact-cent cross-engine parity, Authorized View + Row-Level Security isolation, and verified zero-residual teardown. [Architecture and execution boundaries](docs/architecture.md) · [BigQuery controls](docs/bigquery.md).

## Fifteen models, explicit grains

| Model boundary | Grain and decision |
|---|---|
| `dim_account` | One effective interval per account; SCD2 region/owner changes use `[valid_from, valid_to)` |
| `dim_date` | One reporting day with month-end markers |
| Opportunity daily fact | One opportunity/day; received revisions rebuild the full affected opportunity history |
| Booking fact | One signed booking event; amendments remain signed deltas |
| Invoice fact | One invoice/credit line; credits retain their own event date |
| Payment fact | One payment allocation; a receipt is not duplicated across invoice lines |
| Subscription-period fact | One contract/month end; trial, one-time and ended contracts are excluded from ARR |
| Commercial marts | Independently aggregate facts before combining at account/date grain; never join raw financial facts many-to-many |

The remaining models are two staging views and six marts. [Model decisions](docs/architecture.md) and [generated dbt lineage](docs/evidence/dbt-lineage.json).

## Six governed metrics

| Metric | Time basis | Important qualification |
|---|---|---|
| Open pipeline | Period-end balance | Never sum daily snapshots |
| Net bookings | Booking/amendment event date | Contract commitment, not CRM pipeline or invoicing |
| Net invoiced | Invoice/credit line date | Not recognized revenue |
| Cash received | Payment allocation date | Allocated receipts only; not the bank balance |
| Period-end ARR | Month-end eligible contracts | Annualized recurring fees; not recognized revenue |
| Opportunity-cohort win rate | Creation cohort, 30-day window | Exclude immature opportunities; aggregate counts, not percentages |

[Metric contracts](metrics/catalog.json) specify owners, grains, permitted dimensions, filters, null behavior, additivity, versions and caveats. SQL implements the definitions; the JSON catalog documents them. There is no custom metric-expression framework. [Metric semantics](docs/metrics.md).

## Run locally

Use **Python 3.12**, from this repository directory:

```text
python -m venv .venv
```

Activate `.venv\Scripts\Activate.ps1` in Windows PowerShell, or `source .venv/bin/activate` on macOS/Linux. Then:

```text
python -m pip install -r requirements.lock
python -m pip install --no-deps --no-build-isolation -e .
revenue demo --profile enterprise --workspace .local/demo
python -m streamlit run app.py
```

Once Streamlit starts, open the local URL it prints in a browser on the **same computer**. That URL runs on your machine; it is not a publicly hosted app. For a no-install review, use the [recorded commercial report](docs/evidence/commercial-review.md) and [screenshots](docs/images/commercial-review.jpg) above. The demo loads sources, runs actual `dbt build`, checks dbt quality gates and enterprise scale/economic invariants, publishes a review and generates dbt docs. It refuses to overwrite an existing workspace: use a different workspace name for another run. To view another publication, set `REVENUE_PUBLICATION` to its `published` directory.

Use the exact fixture or generate the optional larger sources separately:

```text
revenue demo --profile fixture --workspace .local/fixture
revenue generate --profile stress --output .local/stress-sources
```

The optional stress profile uses 180,000 accounts and a multi-million-row source workload (37.38M `fct_opportunity_daily` rows). It was measured locally in the controlled selective rebuild study and executed natively on Google Cloud BigQuery (`g4str02`), while remaining outside the default local demo publication. No production capacity SLA is claimed. [Source economics, profiles and measured local runs](docs/profiles.md) · [Native BigQuery scale evidence](docs/evidence/bigquery/README.md).

Separate analyst consumption:

```text
revenue export --publication .local/demo/published --region ALL --output .local/analyst.csv
```

Supply `--expected-release <identifier>` to reject a stale consumer request. Enterprise regions are `ALL`, `East`, `North`, `West`, `EMEA` and `APAC`. The app also provides segment/offering selectors for the subscription-portfolio table; those selectors do not change the six region-filtered cards. The report window is intentionally Q1 2026; changing it requires compatible source/calendar coverage and a full rebuild, not editing the dashboard.

## Controlled selective rebuilds

Three paired repetitions at both the 60,000-account enterprise profile and 180,000-account stress profile compare the original build with an opt-in affected-account candidate, with exact content checks across all 15 models. The candidate reduced aggregation work but regressed total build time; the original default is retained. [Measured results, resource costs and failure acceptance](docs/evidence/performance/report.md) · [Contracts and reproduction](docs/performance.md). These are local synthetic measurements, separate from historical native Snowflake acceptance.

## Native BigQuery scale acceptance

An additive native BigQuery lane (`bigquery_dbt/`, `infra/bigquery-acceptance/`, `scripts/*bigquery*.py`) executed the same 15-model graph, 30 dbt tests, and synthetic USD metric contract natively on Google Cloud BigQuery (`us-central1`, Free Trial credits) across **Fixture (`g3fix03`)**, **Enterprise (`g4ent02`, 12.47M `fct_opportunity_daily` rows)**, and **Stress (`g4str02`, 37.38M `fct_opportunity_daily` rows)**:

| Tier (Run ID) | Scale (`fct_opportunity_daily` / `mart_pipeline`) | 6 dbt Builds (90m / 180t) | Exact-Cent Parity | Pruning (1-Day / Cluster) | Confirmed Provider Billed Bytes (Pre-Free-Tier List-Price Equiv.) | Conservative Ledger Exposure |
|---|---:|---:|---|---|---|---|
| **Fixture (`g3fix03`)** | `362` / `295` | Passed (15/15 parity) | `24/24` (`0` drift) | `-98.7%` proc / `-16.3%` | `7.08 GB` (`CA$0.0583`) | `CA$0.1600` (`CA$0.4245` Gate 3 total) |
| **Enterprise (`g4ent02`)** | `12,470,664` / `5,395,893` | `86.9–106.2s` (`15/15` parity) | `36/36` (`0` drift) | `-98.89%` proc (`-91.30%` billed) / `-17.40%` | `34.94 GB` (`CA$0.2880`) | `CA$0.8204` (incl. `10 GB` RLS reserve + `CA$0.45` storage reserve) |
| **Stress (`g4str02`)** | `37,375,442` / `16,188,545` | `109.9–141.5s` (`15/15` parity) | `36/36` (`0` drift) | `-98.89%` proc (`-97.08%` billed) / `-52.63%` | `98.11 GB` (`CA$0.8086`) | `CA$2.1059` (incl. `30 GB` RLS reserve + `CA$1.05` storage reserve) |

Across a **3.00×** data increase from Enterprise (`2,434,554` source rows) to Stress (`7,289,734` source rows), native BigQuery dbt execution scaled sub-linearly (**1.22×–1.33×** build latency, **2.22×** slot time, **0 B** shuffle spill), verified **4 positive** and **14 negative** Authorized View + Row-Level Security probes per tier, reconciled **100%** of submitted provider jobs (`510/510`, `528/528`, `528/528`), and completed independently verified zero-residual 404 teardowns. Cumulative conservative ledger exposure across all 6 campaign runs—including 3 transparently preserved prior failed attempts (`g3fix01`, `g3fix02`, `g4ent01`)—was **CA$4.1707** under the **CA$15.00** ceiling (`182.73 GB` confirmed provider billed bytes / **CA$1.5061** pre-Free-Tier list-price equivalent; actual invoiced Google Cloud Billing charges are not reported here). Gate 3 Fixture (`g3fix03`) ran on the initial verifier snapshot while Gate 4 Enterprise/Stress (`g4ent02`, `g4str02`) ran on the exact-cent DuckDB oracle verifier revision. [BigQuery architecture & controls](docs/bigquery.md) · [Consolidated BigQuery evidence](docs/evidence/bigquery/README.md) · [Campaign summary JSON](docs/evidence/bigquery/campaign-summary.json).

## Configure Snowflake

Follow [the Snowflake runbook and one-time owner handoff](docs/snowflake.md), review [bootstrap grants and the fixture resource guard](snowflake/bootstrap.sql), and configure the separate runner/reader identities documented in [.env.example](.env.example). Key files stay outside this repository.

```text
python scripts/verify_snowflake.py --require-cloud --profile fixture
```

With credentials this loads synthetic tables into the dedicated `REVENUE_METRICS_DEMO` database, runs dbt under `RMP_BUILD`, and exercises the `RMP_CONSUMER` role. **It replaces the demo RAW tables; never point this exercise at business data.** Without credentials it reports pending and exits nonzero when `--require-cloud` is used.

**[Native Snowflake fixture acceptance passed](docs/evidence/snowflake/fixture/README.md):** baseline, late-correction incremental and independent full-refresh builds each passed all 15 models and 30 dbt tests. All model multisets matched; consumer RBAC denials and publication safety checks executed successfully. Sanitized evidence retains 461 query IDs. This verifies the managed-warehouse fixture path on its original historical model version. The current USD metric-unit revision has not been rerun natively; enterprise-scale Snowflake performance and final billed consumption are not claimed.

## Failures and tests

```text
python scripts/verify.py
```

The verifier runs dependency/lint checks, Python/integration/Streamlit tests, real dbt builds, incremental versus clean-release comparison, definition-change evidence, generated docs and Markdown link checks. It uses a new isolated working directory each time.

The verifier regenerates enterprise sources twice and compares their file hashes, runs actual enterprise initial/incremental/full builds, checks model multiset signatures and exact publication equality, and exercises both consumer paths. Small-fixture tests retain exact full-row comparisons.

Tests cover fanout, SCD2 boundaries, amendments, credits, backdated corrections, obsolete snapshot removal, ratio rollups, immature cohorts, snapshot additivity, ARR eligibility, missing coverage, orphan accounts, metric versions, stale/tampered results, and failed transformation/promotion preserving the last validated release. [Scenario-to-test map](docs/testing.md).

## Generated evidence

- [Commercial review](docs/evidence/commercial-review.md) and [analyst export](docs/evidence/analyst-export.csv)
- [Enterprise corrections and discrepancy examples](docs/evidence/modeling-cases.json)
- [Exact fixture review](docs/evidence/fixture/commercial-review.md) and [fixture fanout cases](docs/evidence/fixture/modeling-cases.json)
- [Dataset manifest](docs/evidence/dataset-manifest.json), [scale summary](docs/evidence/scale-summary.json) and [measured local execution](docs/evidence/enterprise-verification.json)
- [ARR definition-change impact](docs/evidence/fixture/definition-change.json)
- [Executed dbt results](docs/evidence/dbt-results.json) and [lineage](docs/evidence/dbt-lineage.json)
- [Local verification](docs/evidence/verification.json) and [credential-free Snowflake availability check](docs/evidence/snowflake-status.json)
- [Executed native Snowflake fixture acceptance](docs/evidence/snowflake/fixture/README.md), [model comparisons](docs/evidence/snowflake/fixture/model-comparisons.json), [RBAC/publication results](docs/evidence/snowflake/fixture/verification.json) and [resource measurements](docs/evidence/snowflake/fixture/resource-consumption.json)
- [Executed native BigQuery scale acceptance (Fixture, Enterprise & Stress)](docs/evidence/bigquery/README.md), [campaign summary](docs/evidence/bigquery/campaign-summary.json), [Fixture (`g3fix03`)](docs/evidence/bigquery/fixture/artifact-sha256.json), [Enterprise (`g4ent02`)](docs/evidence/bigquery/enterprise/artifact-sha256.json) and [Stress (`g4str02`)](docs/evidence/bigquery/stress/artifact-sha256.json)

[Hosted commercial analytics verification](https://github.com/rlbsem/revenue-metrics-platform/actions/workflows/verify.yml) runs on Windows and Ubuntu. It validates local behavior and the source binding of archived native evidence; it does not execute new cloud warehouse queries. Historical native Snowflake acceptance uses the exact fixture on its prior unit version, while the additive native BigQuery campaign verified the current synthetic USD contract across Fixture, Enterprise ($754.39M ARR), and Stress ($2.26B ARR) scales.

To create a clean upload ZIP after verification, run `python scripts/package.py`. The package manifest covers every delivered file except itself; the ZIP is reopened and every recorded hash is checked. Local databases, caches, virtual environments and credential files are excluded.

## Scope and limitations

This implementation focuses on commercial metric definitions, modeling grains, source history and publication controls. It uses one currency, one reporting quarter and fixed synthetic customer identities. It does not implement accounting compliance, causal attribution, a live CRM connector or production-scale benchmarking.

The Streamlit app reads a validated release; it is not a live warehouse session. The Snowflake verifier separately exercises a real warehouse consumer when configured. Source coverage is supplied evidence, not an independent completeness guarantee. Local file integrity hashes detect changes but do not defend against a filesystem administrator. See [operating boundaries](docs/architecture.md).

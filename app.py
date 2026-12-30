"""Business review of a validated release, never an independently calculated dashboard."""

from html import escape
import os
from pathlib import Path

import pandas as pd
import streamlit as st

from revenue_platform.consumer import analyst_csv, metric_rows, review

st.set_page_config(
    page_title="Commercial Review | Revenue Metrics Platform",
    layout="wide",
    initial_sidebar_state="collapsed",
)

st.markdown(
    """
<style>
  :root {
    --rmp-masthead: #192730;
    --rmp-ground: #f6f6f3;
    --rmp-surface: #ffffff;
    --rmp-tint: #f9f9f6;
    --rmp-ink: #1a1f24;
    --rmp-ink-sec: #3b454e;
    --rmp-muted: #55606a;
    --rmp-rule: #cfd4d0;
    --rmp-rule-soft: #e5e8e4;
    --rmp-accent: #1b4d5e;
    --rmp-bronze: #8c5a18;
    --rmp-bronze-bg: #fbf8f1;
    --rmp-bronze-border: #d9c59c;
  }
  .stApp {
    background-color: var(--rmp-ground);
    color: var(--rmp-ink);
    font-family: "Segoe UI", system-ui, -apple-system, sans-serif;
  }
  header[data-testid="stHeader"] {
    display: none;
  }
  .block-container {
    max-width: 1420px;
    padding-top: 1.4rem !important;
    padding-bottom: 2.5rem !important;
  }
  div[data-testid="stCaptionContainer"],
  div[data-testid="stCaptionContainer"] p {
    color: #47525c !important;
    opacity: 1 !important;
  }
  .rmp-masthead {
    background: var(--rmp-surface);
    color: var(--rmp-ink);
    border-top: 4px solid var(--rmp-accent);
    border-bottom: 2px solid var(--rmp-ink);
    border-left: 1px solid var(--rmp-rule);
    border-right: 1px solid var(--rmp-rule);
    padding: 14px 20px;
    margin-bottom: 16px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 16px;
    flex-wrap: wrap;
  }
  .rmp-brand {
    display: flex;
    flex-direction: column;
    gap: 2px;
  }
  .rmp-brand-kicker {
    font-family: "Cascadia Mono", "Consolas", ui-monospace, monospace;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.08em;
    text-transform: uppercase;
    color: var(--rmp-accent);
  }
  .rmp-brand-title {
    font-family: Georgia, "Cambria", "Times New Roman", serif;
    font-size: 20px;
    font-weight: 700;
    color: var(--rmp-ink);
    line-height: 1.2;
  }
  .rmp-brand-sub {
    font-size: 12.5px;
    color: var(--rmp-muted);
  }
  .rmp-meta-strip {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }
  .rmp-chip {
    font-family: "Cascadia Mono", "Consolas", ui-monospace, monospace;
    font-size: 11px;
    font-weight: 600;
    padding: 4px 9px;
    border: 1px solid var(--rmp-rule);
    background: var(--rmp-ground);
    color: var(--rmp-ink-sec);
  }
  .rmp-page-head {
    padding-bottom: 12px;
    margin-bottom: 14px;
    border-bottom: 1px solid var(--rmp-rule);
  }
  .rmp-eyebrow {
    font-family: "Cascadia Mono", "Consolas", ui-monospace, monospace;
    font-size: 11px;
    font-weight: 600;
    letter-spacing: 0.05em;
    text-transform: uppercase;
    color: var(--rmp-bronze);
    margin-bottom: 4px;
  }
  .rmp-title {
    font-family: Georgia, "Cambria", "Times New Roman", serif !important;
    font-size: 27px !important;
    font-weight: 700 !important;
    line-height: 1.2 !important;
    letter-spacing: -0.01em;
    color: var(--rmp-ink);
    margin: 0 0 6px !important;
    padding: 0 !important;
  }
  .rmp-subtitle {
    font-size: 14px;
    color: var(--rmp-ink-sec);
    margin: 0;
  }
  div[data-testid="stMetric"] {
    background: var(--rmp-surface);
    border: 1px solid var(--rmp-rule);
    border-left: 3px solid var(--rmp-accent);
    border-radius: 0 !important;
    padding: 12px 14px !important;
  }
  div[data-testid="stMetric"] label[data-testid="stMetricLabel"] p {
    font-size: 12px !important;
    font-weight: 600 !important;
    color: var(--rmp-ink-sec) !important;
  }
  div[data-testid="stMetric"] div[data-testid="stMetricValue"] {
    font-family: "Cascadia Mono", "Consolas", ui-monospace, monospace !important;
    font-variant-numeric: tabular-nums !important;
    font-size: 23px !important;
    font-weight: 700 !important;
    color: var(--rmp-ink) !important;
  }
  .rmp-note {
    background: var(--rmp-bronze-bg);
    border: 1px solid var(--rmp-bronze-border);
    border-left: 4px solid var(--rmp-bronze);
    padding: 12px 16px;
    margin: 12px 0 18px;
    font-size: 13.5px;
    line-height: 1.55;
    color: var(--rmp-ink);
  }
  .rmp-note strong {
    display: block;
    font-family: "Cascadia Mono", "Consolas", ui-monospace, monospace;
    font-size: 11px;
    letter-spacing: 0.04em;
    text-transform: uppercase;
    color: var(--rmp-bronze);
    margin-bottom: 4px;
  }
  .rmp-section {
    font-size: 18px !important;
    font-weight: 650 !important;
    color: var(--rmp-ink);
    padding: 0 0 6px !important;
    margin: 22px 0 8px !important;
    border-bottom: 1px solid var(--rmp-rule);
  }
  .rmp-facts-bar {
    background: var(--rmp-surface);
    border: 1px solid var(--rmp-rule);
    padding: 10px 14px;
    margin: 8px 0 14px;
    font-family: "Cascadia Mono", "Consolas", ui-monospace, monospace;
    font-size: 12px;
    color: var(--rmp-ink-sec);
  }
  .rmp-footer {
    margin-top: 24px;
    padding-top: 12px;
    border-top: 1px solid var(--rmp-rule);
    display: flex;
    justify-content: space-between;
    gap: 12px;
    flex-wrap: wrap;
    font-family: "Cascadia Mono", "Consolas", ui-monospace, monospace;
    font-size: 12px;
    color: var(--rmp-muted);
  }
  div[data-testid="stExpander"] {
    background: var(--rmp-surface);
    border: 1px solid var(--rmp-rule);
    border-radius: 0 !important;
  }
  div[data-testid="stDataFrame"] {
    border: 1px solid var(--rmp-rule);
    background: var(--rmp-surface);
  }
  div[data-testid="stDownloadButton"] button {
    background: var(--rmp-accent);
    color: #ffffff;
    border: 1px solid var(--rmp-accent);
    border-radius: 2px;
    font-weight: 600;
  }
  div[data-testid="stDownloadButton"] button:hover {
    background: #133946;
    border-color: #133946;
    color: #ffffff;
  }
</style>
""",
    unsafe_allow_html=True,
)

publication = Path(os.environ.get("REVENUE_PUBLICATION", ".local/demo/published"))

try:
    result = review(publication)
except (OSError, ValueError, KeyError) as error:
    st.error(f"No valid release available: {error}")
    st.info("Run revenue demo --workspace .local/demo, then refresh.")
    st.stop()

st.markdown(
    f"""
<div class="rmp-masthead">
  <div class="rmp-brand">
    <div class="rmp-brand-kicker">Commercial Finance Briefing &middot; Release-Bound Read Layer</div>
    <div class="rmp-brand-title">Revenue Metrics Platform</div>
    <div class="rmp-brand-sub">Governed quarterly reporting packet &mdash; zero client-side metric recalculation</div>
  </div>
  <div class="rmp-meta-strip">
    <span class="rmp-chip">{escape(str(result["period_start"]))} &rarr; {escape(str(result["period_end"]))}</span>
    <span class="rmp-chip">ARR Policy {escape(str(result["arr_policy"]))}</span>
    <span class="rmp-chip">{escape(str(result["target"]).upper())}</span>
  </div>
</div>
<div class="rmp-page-head">
  <div class="rmp-eyebrow">Quarterly Commercial Finance Ledger &middot; Synthetic B2B Subscription Business</div>
  <h1 class="rmp-title">Quarterly commercial review and metric reconciliation</h1>
  <p class="rmp-subtitle">Q1 2026 &middot; All monetary figures in USD &middot; Read directly from a validated release without browser recalculation &middot; No accounting compliance claim</p>
</div>
""",
    unsafe_allow_html=True,
)

region = st.selectbox(
    "Reporting region",
    ["ALL", *sorted({r["region"] for r in result["metrics"]} - {"ALL"})],
)

rows = metric_rows(result, region)
by_name = {r["metric_id"]: r for r in rows}

labels = [
    ("open_pipeline", "Open pipeline"),
    ("net_bookings", "Net bookings"),
    ("net_invoiced", "Net invoiced"),
    ("cash_received", "Cash received"),
    ("period_end_arr", "Period-end ARR"),
    ("cohort_win_rate", "30-day win rate"),
]

for column, (key, label) in zip(st.columns(6), labels, strict=True):
    row = by_name[key]
    amount = None if row["value"] is None else float(row["value"])
    display = (
        "Not mature"
        if amount is None
        else (
            f"{amount:.1%}"
            if row["unit"] == "ratio"
            else (f"${amount / 1e6:,.2f}M" if abs(amount) >= 1e6 else f"${amount:,.0f}")
        )
    )
    column.metric(label, display)

accounting_note = (
    "Installed ARR &ne; quarterly bookings &ne; quarterly invoicing &ne; quarterly cash. "
    "ARR includes contracts acquired in prior years. Only this quarter&#8217;s signed new business, "
    "renewals and amendments enter bookings. Invoices follow billing schedules; cash follows payment timing."
    if "dataset" in result
    else "Pipeline is potential business. Bookings are signed commitments. Invoices request payment. "
    "Cash records allocations. ARR annualizes eligible recurring contracts; it is not recognized revenue."
)
st.markdown(
    f'<div class="rmp-note"><strong>Commercial Metric Boundary</strong>{accounting_note}</div>',
    unsafe_allow_html=True,
)

if "dataset" in result:
    scale = result["dataset"]
    counts = scale["source_counts"]
    st.markdown(
        f'<div class="rmp-facts-bar">'
        f"{escape(scale['profile'].title())} profile &middot; "
        f"{scale['accounts']:,} accounts &middot; "
        f"{scale['opportunities']:,} opportunities &middot; "
        f"{scale['active_subscriptions']:,} active subscriptions &middot; "
        f"{counts['booking_events']:,} booking components &middot; "
        f"{counts['invoice_lines']:,} invoice lines &middot; "
        f"{counts['payment_allocations']:,} payment allocations &middot; "
        f"Seed {escape(str(scale['seed']))}"
        f"</div>",
        unsafe_allow_html=True,
    )

if "dataset" in result:
    timeline = result["dataset"].get("timeline")
    if timeline:
        st.caption(
            f"Established customer base · {timeline['active_accounts_without_q1_bookings']:,} "
            "active accounts have no Q1 booking. Their eligible contracts still contribute ARR."
        )
        with st.expander("Installed base and this quarter's commercial activity"):
            st.dataframe(
                pd.DataFrame(timeline["acquisition_years"]), hide_index=True, width="stretch"
            )
            st.dataframe(
                pd.DataFrame(timeline["q1_commercial_events"]), hide_index=True, width="stretch"
            )
            st.caption(
                "Renewals carry prior-quarter opportunity creation dates. Current-quarter sales cohorts include open, won and lost expansion/retention proposals; installed customers are not assigned automatic Q1 wins."
            )

st.markdown(
    '<h2 class="rmp-section">Account-level reconciliation bridge</h2>',
    unsafe_allow_html=True,
)
st.caption(
    "Company-wide account bridge: 20 high-variance, reproducible records across Enterprise, Mid-market and SMB. This is not a statistical sample. Region filters affect the six cards only. All monetary amounts in USD."
)

bridge = []
for item in result["bridge"]:
    bridge.append(
        {
            "Account": item.get("account_name", item["account_id"]),
            **({"Segment": item["segment"]} if "segment" in item else {}),
            **{
                label: f"${float(item[key]):,.0f}"
                for key, label in [
                    ("bookings", "Bookings"),
                    ("invoiced", "Net invoices"),
                    ("cash", "Cash"),
                    ("bookings_less_invoices", "Bookings minus invoices"),
                    ("invoices_less_cash", "Invoice / cash gap"),
                ]
            },
        }
    )

st.dataframe(pd.DataFrame(bridge), hide_index=True, width="stretch")

st.write(
    "The first gap reflects signed commitments, billing schedules and amendments. "
    "The second compares quarterly invoice and cash flows; collections may settle opening invoices. It is not an accounts-receivable balance."
)

for item in result["bridge"][:3]:
    st.caption(f"{item.get('account_name', item['account_id'])}: {item['explanation']}.")

if "dataset" in result:
    with st.expander("Subscription portfolio · segment and offering"):
        portfolio = pd.DataFrame(result["dataset"]["portfolio"])
        segment = st.selectbox("Portfolio segment", ["ALL", *sorted(portfolio["segment"].unique())])
        product = st.selectbox(
            "Portfolio offering", ["ALL", *sorted(portfolio["product"].unique())]
        )
        if segment != "ALL":
            portfolio = portfolio[portfolio["segment"] == segment]
        if product != "ALL":
            portfolio = portfolio[portfolio["product"] == product]
        st.caption(
            "Company-wide period-end contract counts and governed ARR fact rollups. These selectors filter this table only; the six commercial cards use reporting region."
        )
        st.dataframe(portfolio, hide_index=True, width="stretch")

left_col, right_col = st.columns([1, 1.2], gap="large")
with left_col:
    st.markdown(
        '<h2 class="rmp-section">Source coverage &amp; release confidence</h2>',
        unsafe_allow_html=True,
    )
    coverage = pd.DataFrame(result["coverage"])[
        ["source_name", "complete_from", "complete_through"]
    ]
    coverage.columns = ["Source", "Covered from", "Covered through"]
    st.dataframe(coverage, hide_index=True, width="stretch")
    st.caption(
        "Coverage is a supplied source assertion checked before release, not independent proof of upstream completeness."
    )
    st.write(f"Immature opportunities excluded: **{by_name['cohort_win_rate']['excluded']}**")
    st.write(
        "Source corrections restate historical results; the release identifier preserves the reviewed version."
    )

with right_col:
    st.markdown(
        '<h2 class="rmp-section">Cohort maturity schedule</h2>',
        unsafe_allow_html=True,
    )
    st.dataframe(pd.DataFrame(result["cohorts"]), hide_index=True, width="stretch")

st.markdown(
    '<h2 class="rmp-section">Governed metric definitions</h2>',
    unsafe_allow_html=True,
)
for key, label in labels:
    row = by_name[key]
    definition = next(
        d
        for d in result["definitions"]
        if d["metric_id"] == key and d["version"] == row["definition_version"]
    )
    with st.expander(f"{label} · v{definition['version']} · {definition['owner']}"):
        st.write(definition["definition"])
        for field in ("grain", "time_basis", "filters", "null_behavior", "additivity", "caveats"):
            st.write(f"**{field.replace('_', ' ').capitalize()}:** {definition[field]}")

st.download_button(
    "Download analyst CSV — same metrics",
    analyst_csv(result, region),
    file_name="commercial-review.csv",
    mime="text/csv",
)

st.markdown(
    f"""
<div class="rmp-footer">
  <span>Validated release: {escape(str(result["release_id"]))}</span>
  <span>Reporting period: {escape(str(result["period_start"]))} to {escape(str(result["period_end"]))} &middot; {escape(str(result["target"]))} execution</span>
</div>
""",
    unsafe_allow_html=True,
)

"""Streamlit dashboard over the dbt marts."""
from __future__ import annotations

import os

import altair as alt
import pandas as pd
import snowflake.connector
import streamlit as st

st.set_page_config(page_title="GitHub Activity Lakehouse", page_icon="📈", layout="wide")


def cfg(key: str, default: str | None = None) -> str | None:
    """Read from Streamlit secrets ([snowflake] table) first, then environment variables."""
    try:
        if "snowflake" in st.secrets and key in st.secrets["snowflake"]:
            return str(st.secrets["snowflake"][key])
    except Exception:  # no secrets file present
        pass
    return os.getenv(f"SNOWFLAKE_{key.upper()}", default)


DB = cfg("database", "GH_LAKEHOUSE")
SCHEMA = os.getenv("DBT_SCHEMA", cfg("dbt_schema", "ANALYTICS"))
MARTS = f"{DB}.{SCHEMA}_MARTS"


@st.cache_resource
def get_conn():
    params = dict(
        account=cfg("account"),
        user=cfg("user"),
        role=cfg("role", "LAKEHOUSE_ROLE"),
        warehouse=cfg("warehouse", "LAKEHOUSE_WH"),
        database=DB,
        session_parameters={"QUERY_TAG": "gh-lakehouse-dashboard"},
    )
    key_path = cfg("private_key_path")
    if key_path and os.path.exists(key_path):
        params["private_key_file"] = key_path
    else:
        params["password"] = cfg("password")
    return snowflake.connector.connect(**params)


@st.cache_data(ttl=600, show_spinner=False)
def run(sql: str, params: tuple = ()) -> pd.DataFrame:
    with get_conn().cursor() as cur:
        cur.execute(sql, params)
        cols = [c[0].lower() for c in cur.description]
        df = pd.DataFrame(cur.fetchall(), columns=cols)
    return df


st.title("📈 GitHub Activity Lakehouse")
st.caption("GH Archive → S3 → Snowflake → dbt → Streamlit")

try:
    anchor = run(f"select max(event_date) as d from {MARTS}.mart_bot_vs_human_daily")["d"][0]
except Exception as exc:  # noqa: BLE001
    st.error(f"Could not read {MARTS}. Did `dbt build` run? ({exc})")
    st.stop()

if anchor is None:
    st.warning("The marts are empty. Load some data first (see README).")
    st.stop()

days = st.sidebar.slider("Window (days, ending at latest data)", 1, 30, 7)
end = pd.to_datetime(anchor).date()
start = end - pd.Timedelta(days=days - 1)
st.sidebar.write(f"**{start} → {end}**")

# ---- KPIs
kpi = run(
    f"select sum(events) as events, sum(case when is_bot then events else 0 end) as bot_events "
    f"from {MARTS}.mart_bot_vs_human_daily where event_date between %s and %s",
    (start, end),
)
repos = run(
    f"select count(distinct repo_id) as repos from {MARTS}.mart_daily_repo_activity where event_date between %s and %s",
    (start, end),
)
events = int(kpi["events"][0] or 0)
bot_events = int(kpi["bot_events"][0] or 0)
c1, c2, c3 = st.columns(3)
c1.metric("Events", f"{events:,}")
c2.metric("Active repos", f"{int(repos['repos'][0]):,}")
c3.metric("Bot share", f"{(bot_events / events * 100 if events else 0):.1f}%")

# ---- Fastest-growing repos by language
st.subheader("Most-starred repos")
top = run(
    f"""select repo_name, coalesce(primary_language, 'Unknown') as language,
               sum(stars) as stars, sum(forks) as forks, sum(prs_opened) as prs_opened, sum(events) as events
        from {MARTS}.mart_daily_repo_activity
        where event_date between %s and %s
        group by 1, 2 order by stars desc limit 500""",
    (start, end),
)
langs = sorted(top["language"].unique())
picked = st.multiselect("Language filter", langs)
view = top[top["language"].isin(picked)] if picked else top
st.dataframe(view.head(25), use_container_width=True, hide_index=True)

st.subheader("Stars per day by language (top 8)")
by_lang = run(
    f"""select event_date, coalesce(primary_language, 'Unknown') as language, sum(stars) as stars
        from {MARTS}.mart_daily_repo_activity where event_date between %s and %s
        group by 1, 2""",
    (start, end),
)
top_langs = by_lang.groupby("language")["stars"].sum().nlargest(8).index
by_lang = by_lang[by_lang["language"].isin(top_langs)]
st.altair_chart(
    alt.Chart(by_lang).mark_line(point=True).encode(x="event_date:T", y="stars:Q", color="language:N"),
    use_container_width=True,
)

left, right = st.columns(2)

with left:
    st.subheader("Peak PR hours (UTC)")
    pr = run(
        f"""select event_hour, sum(prs_opened) as opened, sum(prs_merged) as merged
            from {MARTS}.mart_pr_activity_by_hour where event_date between %s and %s group by 1 order by 1""",
        (start, end),
    ).melt("event_hour", var_name="kind", value_name="prs")
    st.altair_chart(
        alt.Chart(pr).mark_bar().encode(x="event_hour:O", y="prs:Q", color="kind:N", xOffset="kind:N"),
        use_container_width=True,
    )

with right:
    st.subheader("Bot vs human events")
    bh = run(
        f"""select event_date, iff(is_bot, 'bot', 'human') as actor_type, events
            from {MARTS}.mart_bot_vs_human_daily where event_date between %s and %s""",
        (start, end),
    )
    st.altair_chart(
        alt.Chart(bh).mark_area().encode(x="event_date:T", y="events:Q", color="actor_type:N"),
        use_container_width=True,
    )

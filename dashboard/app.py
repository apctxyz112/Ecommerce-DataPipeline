"""Streamlit BI & Analytics Dashboard for the Olist Gold Data Warehouse."""

from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

GOLD_DB_PATH = Path(__file__).resolve().parent.parent / "warehouse" / "olist_gold.duckdb"

st.set_page_config(page_title="Olist E-Commerce Gold Warehouse BI", layout="wide")
st.title("Olist E-Commerce Data Warehouse — BI & Analytics")
st.caption("Powered by Medallion Lakehouse (Delta Lake) + dbt + DuckDB Gold Marts")

if not GOLD_DB_PATH.exists():
    st.error(f"Gold database not found at `{GOLD_DB_PATH}`. Run `python run_pipeline.py --full-demo` first.")
    st.stop()


@st.cache_resource
def get_connection():
    return duckdb.connect(str(GOLD_DB_PATH), read_only=True)


conn = get_connection()

# KPI Row
kpi = conn.execute(
    """
    SELECT
        COUNT(DISTINCT order_id) AS total_orders,
        ROUND(SUM(total_payment_value), 2) AS total_gmv,
        ROUND(AVG(total_payment_value), 2) AS aov,
        ROUND(AVG(avg_review_score), 2) AS avg_review
    FROM main_gold.fct_orders
    WHERE order_status NOT IN ('canceled', 'unavailable')
    """
).fetchone()

c1, c2, c3, c4 = st.columns(4)
c1.metric("Total Valid Orders", f"{kpi[0]:,}")
c2.metric("Total GMV (BRL)", f"R$ {kpi[1]:,.2f}")
c3.metric("Avg Order Value", f"R$ {kpi[2]:,.2f}")
c4.metric("Avg Review Score", f"{kpi[3]} / 5.0")

# Monthly Revenue Trend
st.subheader("Monthly Revenue & Order Volume")
monthly_df = conn.execute(
    """
    SELECT
        year_month,
        SUM(total_revenue) AS revenue,
        SUM(total_orders) AS orders
    FROM main_gold.mart_daily_revenue
    WHERE order_status NOT IN ('canceled', 'unavailable')
      AND year_month IS NOT NULL
    GROUP BY year_month
    ORDER BY year_month
    """
).fetchdf()

col_left, col_right = st.columns(2)
with col_left:
    fig_rev = px.line(monthly_df, x="year_month", y="revenue", markers=True, title="Monthly GMV (BRL)")
    st.plotly_chart(fig_rev, use_container_width=True)

with col_right:
    fig_ord = px.bar(monthly_df, x="year_month", y="orders", title="Monthly Orders")
    st.plotly_chart(fig_ord, use_container_width=True)

# Top Product Categories & Customer RFM Segments
col_a, col_b = st.columns(2)
with col_a:
    st.subheader("Top 10 Product Categories by GMV")
    cat_df = conn.execute(
        """
        SELECT
            p.product_category_name_english AS category,
            ROUND(SUM(oi.price), 2) AS gmv
        FROM main_gold.fct_order_items oi
        JOIN main_gold.dim_products p ON oi.product_id = p.product_id
        GROUP BY 1
        ORDER BY 2 DESC
        LIMIT 10
        """
    ).fetchdf()
    fig_cat = px.bar(cat_df, x="gmv", y="category", orientation="h", title="Top Categories")
    fig_cat.update_layout(yaxis={"categoryorder": "total ascending"})
    st.plotly_chart(fig_cat, use_container_width=True)

with col_b:
    st.subheader("Customer RFM Segmentation")
    rfm_df = conn.execute(
        """
        SELECT
            rfm_segment,
            COUNT(*) AS customers,
            ROUND(SUM(monetary), 2) AS total_spend
        FROM main_gold.mart_customer_rfm
        GROUP BY 1
        ORDER BY 2 DESC
        """
    ).fetchdf()
    fig_rfm = px.pie(rfm_df, names="rfm_segment", values="customers", title="RFM Segments")
    st.plotly_chart(fig_rfm, use_container_width=True)

# SCD Type 2 Audit View
st.subheader("SCD Type 2 Historical Tracking Audit (Relocated Customers)")
scd_df = conn.execute(
    """
    SELECT
        customer_id,
        customer_city,
        customer_state,
        dbt_valid_from,
        dbt_valid_to,
        is_current
    FROM main_gold.dim_customers
    WHERE customer_id IN (
        SELECT customer_id
        FROM main_gold.dim_customers
        GROUP BY customer_id
        HAVING COUNT(*) > 1
    )
    ORDER BY customer_id, dbt_valid_from
    """
).fetchdf()
st.dataframe(scd_df, use_container_width=True)

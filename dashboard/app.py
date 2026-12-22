import sqlite3
from pathlib import Path

import pandas as pd
import streamlit as st

# 1. Configure dashboard
st.set_page_config(
    page_title="Retail Sales Dashboard",
    page_icon="📊",
    layout="wide"
)

st.title("Retail Sales Dashboard")
st.caption("Data Engineering POC | Gold Layer | SQLite")

# 2. Locate SQLite database
BASE_DIR = Path(__file__).resolve().parents[1]
DB_PATH = BASE_DIR / "database" / "mart.db"

if not DB_PATH.exists():
    st.error("SQLite database not found. Run gold.py first.")
    st.stop()

# 3. Read Gold reporting data
with sqlite3.connect(DB_PATH) as conn:
    sales = pd.read_sql_query(
        "SELECT * FROM sales_detail",
        conn
    )

# 4. Check data availability
if sales.empty:
    st.warning("No sales data available.")
    st.stop()

# 5. Sidebar filters
st.sidebar.header("Filters")

cities = sorted(sales["city"].dropna().unique())

selected_cities = st.sidebar.multiselect(
    "Select Cities",
    options=cities,
    default=cities
)

categories = sorted(sales["category"].dropna().unique())

selected_categories = st.sidebar.multiselect(
    "Select Categories",
    options=categories,
    default=categories
)

# 6. Apply filters
filtered_sales = sales[
    sales["city"].isin(selected_cities)
    & sales["category"].isin(selected_categories)
].copy()

# 7. Calculate KPIs
total_revenue = filtered_sales["revenue"].sum()
total_quantity = filtered_sales["quantity"].sum()
total_transactions = filtered_sales["sale_id"].nunique()

# 8. Display KPIs
col1, col2, col3 = st.columns(3)

col1.metric(
    "Total Revenue",
    f"₹{total_revenue:,.2f}"
)

col2.metric(
    "Total Quantity Sold",
    f"{total_quantity:,}"
)

col3.metric(
    "Total Transactions",
    f"{total_transactions:,}"
)

st.divider()

# 9. Revenue by product
st.subheader("Revenue by Product")

product_revenue = (
    filtered_sales.groupby("product_name")["revenue"]
    .sum()
    .sort_values(ascending=False)
)

st.bar_chart(product_revenue)

# 10. Revenue by city
st.subheader("Revenue by City")

city_revenue = (
    filtered_sales.groupby("city")["revenue"]
    .sum()
    .sort_values(ascending=False)
)

st.bar_chart(city_revenue)

# 11. Quantity by product
st.subheader("Quantity Sold by Product")

product_quantity = (
    filtered_sales.groupby("product_name")["quantity"]
    .sum()
    .sort_values(ascending=False)
)

st.bar_chart(product_quantity)

# 12. Detailed sales table
st.subheader("Detailed Sales Records")

st.dataframe(
    filtered_sales,
    use_container_width=True
)

# 13. Download filtered data
csv = filtered_sales.to_csv(index=False)

st.download_button(
    label="Download Filtered Sales CSV",
    data=csv,
    file_name="filtered_sales.csv",
    mime="text/csv"
)

st.success("Dashboard loaded successfully!")
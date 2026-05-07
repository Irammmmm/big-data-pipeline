"""
Books Analytics Dashboard — Streamlit
======================================
Run with:  streamlit run dashboard.py
Requires data loaded by the Airflow pipeline first.
"""
import pandas as pd
import plotly.express as px
import pymongo
import streamlit as st

MONGO_URI = "mongodb://localhost:27017"
MONGO_DB = "books_pipeline"


@st.cache_data(ttl=60)
def load_data():
    client = pymongo.MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    scraped = list(db.books_scraped.find({}, {"_id": 0}))
    api_books = list(db.books_api.find({}, {"_id": 0}))
    metrics = db.books_metricas.find_one({}, {"_id": 0})
    client.close()
    return scraped, api_books, metrics


def main():
    st.set_page_config(page_title="Books Analytics", page_icon="📚", layout="wide")
    st.title("📚 Books Analytics Dashboard")

    with st.spinner("Cargando datos desde MongoDB..."):
        scraped, api_books, metrics = load_data()

    if not scraped:
        st.warning("Sin datos disponibles. Ejecuta el pipeline de Airflow primero.")
        st.stop()

    df = pd.DataFrame(scraped)

    # ── KPIs ──────────────────────────────────────────────────────────────────
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Libros Scrapeados", len(scraped))
    c2.metric("Libros API", len(api_books))
    if metrics:
        c3.metric("Precio Promedio", f"£{metrics['price_stats']['avg']:.2f}")
        c4.metric("Categorias", len(metrics["books_by_category"]))
        st.caption(f"Ultima actualizacion: {metrics.get('generated_at', 'N/A')}")

    st.divider()

    # ── Row 1: Price histogram + Books by category ────────────────────────────
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Histograma de precios")
        fig = px.histogram(
            df, x="price", nbins=30,
            labels={"price": "Precio (GBP)", "count": "Cantidad"},
            color_discrete_sequence=["#636EFA"],
        )
        fig.update_layout(bargap=0.05)
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Libros por categoria")
        cat_df = df["category"].value_counts().reset_index()
        cat_df.columns = ["Categoria", "Cantidad"]
        fig = px.bar(
            cat_df.head(15), x="Cantidad", y="Categoria", orientation="h",
            color="Cantidad", color_continuous_scale="Blues",
        )
        fig.update_layout(yaxis={"categoryorder": "total ascending"}, showlegend=False)
        st.plotly_chart(fig, use_container_width=True)

    # ── Row 2: Rating distribution + Price range pie ──────────────────────────
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Distribucion de ratings")
        r_df = df["rating"].value_counts().sort_index().reset_index()
        r_df.columns = ["Rating", "Cantidad"]
        r_df["Rating"] = r_df["Rating"].map(
            {1: "1 estrella", 2: "2 estrellas", 3: "3 estrellas", 4: "4 estrellas", 5: "5 estrellas"}
        )
        fig = px.bar(
            r_df, x="Rating", y="Cantidad",
            color_discrete_sequence=["#FFA15A"],
        )
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Distribucion por rango de precio")
        if "price_range" in df.columns:
            ORDER = ["economico", "estandar", "premium"]
            fig = px.pie(
                df, names="price_range",
                color_discrete_sequence=px.colors.qualitative.Pastel,
                category_orders={"price_range": ORDER},
            )
            st.plotly_chart(fig, use_container_width=True)

    # ── Row 3: Top 10 most expensive + Top 10 best rated ─────────────────────
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Top 10 libros mas caros")
        top_exp = df.nlargest(10, "price")[["title", "price", "category"]].copy()
        fig = px.bar(
            top_exp, x="price", y="title", orientation="h",
            labels={"price": "Precio (GBP)", "title": ""},
            color="price", color_continuous_scale="Reds",
        )
        fig.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Top 10 libros mejor calificados")
        top_rated = (
            df.sort_values(["rating", "title"], ascending=[False, True])
            .head(10)[["title", "rating", "category"]]
        )
        fig = px.bar(
            top_rated, x="rating", y="title", orientation="h",
            labels={"rating": "Rating", "title": ""},
            color="rating", color_continuous_scale="Greens",
        )
        fig.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig, use_container_width=True)

    # ── Filterable table ──────────────────────────────────────────────────────
    st.divider()
    st.subheader("Tabla de libros con filtros")

    col1, col2, col3 = st.columns(3)
    with col1:
        title_filter = st.text_input("Buscar por titulo")
    with col2:
        cat_filter = st.multiselect("Filtrar por categoria", options=sorted(df["category"].unique()))
    with col3:
        rating_filter = st.multiselect("Filtrar por rating", options=sorted(df["rating"].unique()))

    mask = pd.Series(True, index=df.index)
    if title_filter:
        mask &= df["title"].str.contains(title_filter, case=False, na=False)
    if cat_filter:
        mask &= df["category"].isin(cat_filter)
    if rating_filter:
        mask &= df["rating"].isin(rating_filter)

    display_cols = ["title", "price", "rating", "category", "availability"]
    if "price_range" in df.columns:
        display_cols.append("price_range")

    filtered = df[mask][display_cols].reset_index(drop=True)
    st.dataframe(filtered, use_container_width=True)
    st.caption(f"Mostrando {len(filtered)} de {len(df)} libros")

    if st.button("Recargar datos"):
        st.cache_data.clear()
        st.rerun()


if __name__ == "__main__":
    main()

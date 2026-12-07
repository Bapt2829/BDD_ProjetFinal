from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import pandas as pd
import streamlit as st

from app.dashboard_pg import fetch_mesures_historiques, fetch_villes
from app.dashboard_redis import fetch_live_snapshot

METRIQUES_DISPO = {
    "Température (°C)": "temperature",
    "Humidité (%)": "humidite",
    "Précipitations (mm)": "precipitation",
    "Vitesse du vent": "vitesse_vent",
}

st.set_page_config(page_title="Tableau de bord Météo", layout="wide")
st.title("Tableau de bord Météo — Lots & Temps réel")

vue = st.sidebar.radio(
    "Navigation",
    ["Vue 1 : Historique (PostgreSQL)", "Vue 2 : Valeurs du moment (Redis)"],
)

if vue == "Vue 1 : Historique (PostgreSQL)":
    st.header("Historique des mesures météo (PostgreSQL)")

    now_utc = datetime.now(timezone.utc)
    default_start = (now_utc - timedelta(days=7)).date()
    default_end = now_utc.date()

    c1, c2, c3, c4 = st.columns(4)
    with c1:
        date_debut = st.date_input("Date de début (UTC)", value=default_start)
    with c2:
        date_fin = st.date_input("Date de fin (UTC)", value=default_end)
    with c3:
        try:
            villes = ["Toutes"] + fetch_villes()
        except Exception as exc:
            st.warning(f"Impossible de charger les villes : {exc}")
            villes = ["Toutes"]
        ville_choisie = st.selectbox("Ville", options=villes)
    with c4:
        source_choisie = st.selectbox("Source", options=["Toutes", "historique", "flux"])

    metrique_label = st.selectbox("Variable à tracer", options=list(METRIQUES_DISPO.keys()))
    col_metrique = METRIQUES_DISPO[metrique_label]

    if date_debut > date_fin:
        st.error("La date de début doit être antérieure ou égale à la date de fin.")
    else:
        start_dt = datetime.combine(date_debut, datetime.min.time(), tzinfo=timezone.utc)
        end_dt = datetime.combine(date_fin, datetime.max.time(), tzinfo=timezone.utc)

        try:
            df = fetch_mesures_historiques(start_dt, end_dt, ville_choisie, source_choisie)
            if df.empty:
                st.info("Aucune mesure trouvée sur cette période avec ces filtres.")
            else:
                if ville_choisie == "Toutes":
                    pivot_df = df.pivot_table(
                        index="horodatage",
                        columns="ville",
                        values=col_metrique,
                        aggfunc="mean",
                    )
                    st.subheader(f"{metrique_label} par ville")
                    st.line_chart(pivot_df)
                else:
                    chart_df = df.set_index("horodatage")[[col_metrique]]
                    st.subheader(f"{metrique_label} — {ville_choisie}")
                    st.line_chart(chart_df)

                st.subheader("Données filtrées")
                st.dataframe(df, use_container_width=True)
        except Exception as exc:
            st.error(f"Erreur PostgreSQL : {exc}")

else:
    st.header("Valeurs du moment et indicateurs (Redis)")

    if st.button("Actualiser"):
        st.rerun()

    try:
        snapshot = fetch_live_snapshot()

        if snapshot["maj"]:
            st.caption(f"Dernière mise à jour des statistiques : {snapshot['maj']}")

        cols = st.columns(len(snapshot["metrics"]))
        for idx, item in enumerate(snapshot["metrics"]):
            cols[idx].metric(label=item["label"], value=item["value"])

        st.subheader("Dernières mesures par ville")
        if snapshot["latest"]:
            st.dataframe(pd.DataFrame(snapshot["latest"]), use_container_width=True)
        else:
            st.info("Aucune clé `meteo:latest:*` trouvée dans Redis.")

        st.subheader("Classement par température")
        if snapshot["ranking"]:
            st.dataframe(pd.DataFrame(snapshot["ranking"]), use_container_width=True)
        else:
            st.info("Aucun classement dans `meteo:ranking:temperature`.")

    except Exception as exc:
        st.error(f"Erreur Redis : {exc}")
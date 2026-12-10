from datetime import UTC, datetime, timedelta

import pandas as pd
import psycopg
import redis
import streamlit as st

from app.dashboard_pg import fetch_mesures_historiques, fetch_periode, fetch_villes
from app.dashboard_redis import fetch_live_snapshot

METRIQUES_DISPO = {
    "Température (°C)": "temperature",
    "Humidité (%)": "humidite",
    "Précipitations (mm)": "precipitation",
    "Vitesse du vent (km/h)": "vitesse_vent",
}
COLONNES_REDIS = {
    "horodatage": "horodatage (UTC)",
    "temperature": "température (°C)",
    "humidite": "humidité (%)",
    "precipitation": "précipitations (mm)",
    "vitesse_vent": "vent (km/h)",
}

st.set_page_config(page_title="Tableau de bord Météo", layout="wide")
st.title("Tableau de bord Météo — Lots & Temps réel")

vue = st.sidebar.radio(
    "Navigation",
    ["Vue 1 : Historique (PostgreSQL)", "Vue 2 : Valeurs du moment (Redis)"],
)

if vue == "Vue 1 : Historique (PostgreSQL)":
    st.header("Historique des mesures météo (PostgreSQL)")

    try:
        # Période lue une fois par session : les données simulées sont datées après l'historique,
        # et un défaut qui change à chaque rerun réinitialiserait les dates choisies.
        if st.session_state.get("periode", (None, None))[1] is None:
            st.session_state.periode = fetch_periode()
        debut_donnees, fin_donnees = st.session_state.periode
        if fin_donnees is None:
            st.info("Aucune mesure en base pour l'instant : le chargement par lots est en cours, rechargez la page.")
            st.stop()
        default_end = fin_donnees.date()
        default_start = max(debut_donnees, fin_donnees - timedelta(days=7)).date()

        c1, c2, c3, c4 = st.columns(4)
        with c1:
            date_debut = st.date_input("Date de début (UTC)", value=default_start)
        with c2:
            date_fin = st.date_input("Date de fin (UTC)", value=default_end)
        with c3:
            ville_choisie = st.selectbox("Ville", options=["Toutes"] + fetch_villes())
        with c4:
            source_choisie = st.selectbox("Source", options=["Toutes", "historique", "flux"])

        metrique_label = st.selectbox("Variable à tracer", options=list(METRIQUES_DISPO.keys()))
        col_metrique = METRIQUES_DISPO[metrique_label]

        if date_debut > date_fin:
            st.error("La date de début doit être antérieure ou égale à la date de fin.")
            st.stop()
        start_dt = datetime.combine(date_debut, datetime.min.time(), tzinfo=UTC)
        end_dt = datetime.combine(date_fin, datetime.max.time(), tzinfo=UTC)

        df = fetch_mesures_historiques(start_dt, end_dt, ville_choisie, source_choisie)
    except psycopg.Error as exc:
        st.error(f"Erreur PostgreSQL : {exc}")
        st.stop()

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
        st.dataframe(df, hide_index=True)

else:
    st.header("Valeurs du moment et indicateurs (Redis)")

    @st.fragment(run_every="5s")
    def vue_redis() -> None:
        """Relue toutes les 5 secondes, sans recharger le reste de la page."""
        try:
            snapshot = fetch_live_snapshot()
        except redis.RedisError as exc:
            st.error(f"Erreur Redis : {exc}")
            return

        if snapshot["maj"]:
            st.caption(f"Dernière mise à jour des statistiques : {snapshot['maj']}")

        cols = st.columns(len(snapshot["metrics"]))
        for col, item in zip(cols, snapshot["metrics"]):
            col.metric(label=item["label"], value=item["value"])

        st.subheader("Dernières mesures par ville")
        if snapshot["latest"]:
            st.dataframe(pd.DataFrame(snapshot["latest"]).rename(columns=COLONNES_REDIS), hide_index=True)
        else:
            st.info("Aucune clé `meteo:latest:*` dans Redis : le flux n'a pas encore été consommé.")

        st.subheader("Classement par température")
        if snapshot["ranking"]:
            st.dataframe(pd.DataFrame(snapshot["ranking"]), hide_index=True)
        else:
            st.info("Aucun classement dans `meteo:ranking:temperature`.")

    vue_redis()

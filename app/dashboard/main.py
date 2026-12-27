"""SmartEnergy AI | Tableau décisionnel alimenté exclusivement par FastAPI."""

import csv
from html import escape
from io import StringIO
from pathlib import Path

import plotly.graph_objects as go
import streamlit as st

from api_client import ApiClient, BackendError


PAGES = ("Vue d’ensemble", "Analyse énergétique", "Ressources hydriques", "Intelligence artificielle",
         "Qualité des données", "Monitoring Big Data", "À propos du projet")
PINK, LIGHT, DARK = "#DB2777", "#FCE7F3", "#171717"
COLORS = [PINK, "#75416A", "#B36D96", "#312937"]
REASONS = {"source_blank": "Cellule vide", "source_excel_error": "Erreur Excel"}
SECTIONS = {
    "production_energie": "Production d’énergie", "importations_energie": "Importations d’énergie",
    "consommation_energie": "Consommation d’énergie", "bilan_energetique": "Bilan énergétique",
    "production_electrique": "Production électrique", "consommation_electrique": "Consommation électrique",
    "eau_potable_urbaine": "Eau potable urbaine", "remplissage_barrages": "Remplissage des barrages",
}
CLUSTER_SHORT = {1: "Bas", 2: "Intermédiaire", 3: "Haut"}


def number(value, digits=0):
    return "—" if value is None else f"{value:,.{digits}f}".replace(",", "\u202f").replace(".", ",")


def pct(value, digits=1):
    return "—" if value is None else f"{number(value, digits)} %"


def hero(title, description, eyebrow=None):
    label = f'<p class="eyebrow">{escape(eyebrow)}</p>' if eyebrow else ""
    st.markdown(f'<section class="hero">{label}<h1>{escape(title)}</h1><p>{escape(description)}</p></section>',
                unsafe_allow_html=True)


def cards(*items):
    content = "".join(f'<div class="kpi" title="{escape(detail)}"><div class="kpi-label">{escape(label)}</div>'
                      f'<div class="kpi-value">{escape(str(value))}</div><div class="kpi-detail">{escape(detail)}</div></div>'
                      for label, value, detail in items)
    st.markdown(f'<div class="kpis">{content}</div>', unsafe_allow_html=True)


def callout(title, content):
    st.markdown(f'<div class="callout"><strong>{escape(title)}</strong> {escape(content)}</div>', unsafe_allow_html=True)


def chart(fig, key, *, height=320, ylabel=None):
    fig.update_layout(height=height, margin=dict(l=12, r=12, t=18, b=12), template="plotly_white",
                      paper_bgcolor="white", plot_bgcolor="white", font=dict(color=DARK, size=12),
                      legend=dict(orientation="h", y=-.18, x=0), yaxis_title=ylabel)
    fig.update_xaxes(automargin=True, showgrid=False)
    fig.update_yaxes(automargin=True, gridcolor="#f2e8ef", zerolinecolor="#eadce5")
    st.plotly_chart(fig, key=key, use_container_width=True, config={"displayModeBar": False})


def table(records):
    st.dataframe(records, hide_index=True, use_container_width=True)


def csv_bytes(records):
    output = StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=list(records[0]), delimiter=";")
    writer.writeheader()
    writer.writerows(records)
    return output.getvalue().encode("utf-8-sig")


def pipeline():
    st.markdown('''<ol class="flow"><li>Source officielle<small>Classeur XLSX · data.gov.ma</small></li>
<li>Bronze<small>Rejeu et ingestion Spark</small></li><li>Silver<small>Contrôles et rejets tracés</small></li>
<li>Gold<small>Spark SQL et MLlib</small></li><li>Restitution<small>FastAPI → Streamlit</small></li></ol>''',
                unsafe_allow_html=True)


def provenance(info):
    st.markdown(f'**{info["producer"]}** · Licence [{info["license"]}](https://opendatacommons.org/licenses/odbl/1-0/)')
    st.markdown(f'Observations de **{info["periods"][0]} à {info["periods"][-1]}**. '
                f'Référence distincte **{info["historical_reference"]}**. [Fiche officielle data.gov.ma]({info["resource_url"]})')


def overview(api):
    hero("Vue d’ensemble", "Suivre la consommation électrique et comparer les situations historiques de remplissage.",
         "SmartEnergy AI")
    overview = api.get("overview")
    metrics = api.get("ml/metrics")
    energy = api.get("energy/consumption")["observations"]
    dams = api.get("dams/history")
    dates = overview["provenance"]["periods"]
    cards(("Observations", overview["observations"], "Cellules chronologiques ingérées"),
          ("Taux de qualité", pct(overview["acceptance_pct"]), "Observations acceptées / ingérées"),
          ("Barrages", overview["dam_count"], "Barrages individuels suivis"),
          ("Périodes", len(dates), "Hors moyenne historique"),
          ("Clusters", metrics["k"], "Groupes exploratoires retenus"),
          ("Silhouette", number(metrics["silhouette"], 4), "Score interne d’ajustement"))
    st.subheader("Repères historiques")
    peak = max((r for r in energy if r["consumption_million_kwh"] is not None), key=lambda r: r["consumption_million_kwh"])
    low = min(dams, key=lambda r: r["fill_pct"])
    left, right = st.columns(2)
    with left:
        callout("Électricité", f'La consommation atteint son maximum observé en {peak["period"]} '
                f'avec {number(peak["consumption_million_kwh"], 3)} millions de kWh.')
    with right:
        callout("Barrages", f'{low["dam_name"]} affiche {pct(low["fill_pct"])} en {low["period"]}, '
                f'soit {number(low["gap_to_reference_pp"], 2)} points par rapport à sa référence.')
    st.subheader("Source et couverture")
    provenance(overview["provenance"])


def energy(api):
    hero("Analyse énergétique", "Trajectoire de la consommation nationale et variations entre périodes successives.")
    source = api.get("energy/consumption")["observations"]
    periods = [r["period"] for r in source]
    selected = st.multiselect("Périodes de consommation", periods, default=periods,
                              placeholder="Sélectionner des périodes", key="energy_periods")
    rows = [r for r in source if r["period"] in selected]
    if not rows:
        st.info("Sélectionnez au moins une période pour afficher la consommation.")
        return
    peak = max((r for r in source if r["consumption_million_kwh"] is not None), key=lambda r: r["consumption_million_kwh"])
    cards(("Maximum historique", f'{number(peak["consumption_million_kwh"], 3)}', f'Millions de kWh en {peak["period"]}'),
          ("Périodes affichées", len(rows), "Sélection courante"))
    st.subheader("Consommation électrique nationale")
    trend = go.Figure(go.Scatter(x=[r["period"] for r in rows], y=[r["consumption_million_kwh"] for r in rows],
                                mode="lines+markers", line=dict(color=PINK, width=3), marker=dict(size=9),
                                hovertemplate="%{x} · %{y:,.3f} millions de kWh<extra></extra>"))
    if peak["period"] in selected:
        trend.add_scatter(x=[peak["period"]], y=[peak["consumption_million_kwh"]], mode="markers",
                          marker=dict(size=14, color=DARK), name="Maximum historique",
                          hovertemplate="Maximum · %{y:,.3f}<extra></extra>")
    chart(trend, "energy_trend", ylabel="Millions de kWh")
    st.subheader("Variation par rapport à la période précédente")
    values = [r["change_pct"] for r in rows]
    chart(go.Figure(go.Bar(x=[r["period"] for r in rows], y=values, marker_color=PINK,
                           hovertemplate="%{x} · %{y:+.2f} %<extra></extra>")), "energy_delta", height=245, ylabel="Variation (%)")
    st.caption("Une variation absente correspond à une période sans observation précédente. Le filtre conserve les comparaisons calculées par Spark sur le calendrier complet.")
    result = [{"Période": r["period"], "Consommation (millions de kWh)": r["consumption_million_kwh"],
               "Variation (millions de kWh)": r["change_million_kwh"], "Variation (%)": r["change_pct"]} for r in rows]
    table(result)
    st.download_button("Exporter la sélection en CSV", csv_bytes(result), "smartenergy-consommation.csv", "text/csv")


def water(api):
    hero("Ressources hydriques", "Comparer les taux de remplissage, les rangs et les écarts à la référence historique.")
    dams = api.get("dams")
    source = api.get("dams/history")
    names = {r["dam_id"]: r["dam_name"] for r in dams}
    periods = list(dict.fromkeys(r["period"] for r in source))
    left, right = st.columns(2)
    with left:
        selection = st.multiselect("Barrages", list(names), default=list(names), format_func=names.get,
                                   placeholder="Sélectionner des barrages", key="water_dams")
    with right:
        dates = st.multiselect("Périodes hydriques", periods, default=periods, placeholder="Sélectionner des périodes")
    rows = [r for r in source if r["dam_id"] in selection and r["period"] in dates]
    if not rows:
        st.info("Sélectionnez au moins un barrage et une période.")
        return
    critical = sum(r["fill_pct"] < 20 for r in rows)
    low = sum(20 <= r["fill_pct"] < 40 for r in rows)
    cards(("Sous 20 %", critical, "Seuil critique illustratif"),
          ("De 20 % à moins de 40 %", low, "Seuil bas illustratif"),
          ("Situations affichées", len(rows), "Couples barrage–période"))
    st.caption("Les seuils de 20 % et 40 % sont illustratifs. Les observations historiques ne décrivent pas la situation actuelle des barrages.")
    st.subheader("Évolution et références historiques")
    view = go.Figure()
    for i, (dam_id, dam_name) in enumerate(names.items()):
        group = [r for r in rows if r["dam_id"] == dam_id]
        if not group:
            continue
        x = [r["period"] for r in group]
        view.add_scatter(x=x, y=[r["fill_pct"] for r in group], name=dam_name, mode="lines+markers",
                         line=dict(color=COLORS[i], width=2.5),
                         customdata=[[r["gap_to_reference_pp"], r["historical_fill_pct"]] for r in group],
                         hovertemplate="%{x} · %{y:.1f} %<br>Référence %{customdata[1]:.1f} %<br>Écart %{customdata[0]:+.1f} pts")
        view.add_scatter(x=dates, y=[group[0]["historical_fill_pct"]] * len(dates), name=f"{dam_name} · réf.",
                         mode="lines", line=dict(color=COLORS[i], dash="dot", width=1), opacity=.66, visible="legendonly")
    chart(view, "dam_trend", height=365, ylabel="Remplissage (%)")
    st.caption("Activez une série « réf. » dans la légende pour afficher sa moyenne historique 2010–2015.")
    st.subheader("Classement par période")
    selected = st.selectbox("Période du classement", dates, index=len(dates) - 1)
    ranking = [r for r in api.get("dams/ranking", period=selected) if r["dam_id"] in selection]
    colored = ["#b42335" if r["fill_pct"] < 20 else "#b15b12" if r["fill_pct"] < 40 else PINK for r in ranking]
    rank_chart = go.Figure(go.Bar(x=[r["fill_pct"] for r in ranking],
                                  y=[f'{r["fill_rank"]} · {r["dam_name"]}' for r in ranking], orientation="h",
                                  marker_color=colored, text=[pct(r["fill_pct"]) for r in ranking],
                                  hovertemplate="%{y} · %{x:.1f} %<extra></extra>"))
    rank_chart.update_yaxes(autorange="reversed")
    chart(rank_chart, "dam_rank", height=230)
    st.caption("Les rangs restent ceux du classement Spark sur les quatre barrages pour la période.")
    table([{"Barrage": r["dam_name"], "Période": r["period"], "Taux (%)": r["fill_pct"],
            "Référence (%)": round(r["historical_fill_pct"], 2), "Écart (pts)": round(r["gap_to_reference_pp"], 2),
            "Variation (pts)": None if r["change_pp"] is None else round(r["change_pp"], 2)}
           for r in rows])


def intelligence(api):
    hero("Intelligence artificielle", "Explorer les groupes de remplissage calculés par Spark MLlib.")
    metrics = api.get("ml/metrics")
    clusters = api.get("ml/clusters")
    assignments = api.get("ml/assignments")
    experiments = api.get("ml/experiments")
    comparison = experiments["comparison"]
    retained = next(r for r in comparison if r["configuration"] == metrics["configuration"] and r["k"] == metrics["k"])
    cards(("Configuration retenue", metrics["configuration"], f'Graine {metrics["seed"]} · taux observé'),
          ("Clusters", metrics["k"], "Groupes descriptifs"),
          ("Silhouette interne", number(metrics["silhouette"], 4), "Sur les observations d’ajustement"),
          ("Expérimentations", experiments["total_experiments"], "Essais complets et retraits"))
    st.subheader("Simuler une affectation")
    st.caption("Le taux saisi est transmis au pipeline sauvegardé. L’affectation est exploratoire et descriptive.")
    with st.form("simulation"):
        value = st.slider("Taux de remplissage (%)", 0.0, 100.0, 50.0, step=.1,
                          help="Entrée numérique entre 0 et 100 %. Aucun résultat de simulation n’est ajouté à l’historique.")
        submitted = st.form_submit_button("Analyser", type="primary")
    if submitted:
        st.session_state.pop("simulation_result", None)
        try:
            with st.spinner("Affectation par le pipeline Spark MLlib…"):
                st.session_state.simulation_result = api.classify(value)
        except BackendError as exc:
            st.error(str(exc))
    if result := st.session_state.get("simulation_result"):
        cluster = next((r for r in clusters if r["cluster_id"] == result["cluster_id"]), None)
        callout(result["cluster_name"], f'Taux analysé {pct(result["fill_pct"])} · centroïde {pct(result["centroid_fill_pct"], 2)}.')
        if result["outside_observed_range"]:
            st.warning(f'Taux hors de la plage historique observée ({pct(result["observed_min_pct"])} à {pct(result["observed_max_pct"])}).')
        if cluster:
            st.write(f'**Suivi indicatif.** {cluster["follow_up"]}')
    st.subheader("Distribution et profils")
    chart(go.Figure(go.Bar(x=[CLUSTER_SHORT[r["cluster_order"]] for r in clusters],
                           y=[r["observations"] for r in clusters], marker_color=COLORS[:3],
                           text=[r["observations"] for r in clusters],
                           hovertemplate="%{x} · %{y} observations<extra></extra>")),
          "cluster_distribution", height=265, ylabel="Observations")
    table([{"Groupe": r["cluster_name"], "Effectif": r["observations"], "Centroïde (%)": round(r["centroid_original"]["fill_pct"], 2),
            "Minimum (%)": r["min_fill_pct"], "Maximum (%)": r["max_fill_pct"], "Écart moyen (pts)": round(r["mean_gap_pp"], 2)}
           for r in clusters])
    for row in clusters:
        with st.expander(row["cluster_name"]):
            st.write(row["interpretation"])
            st.write(f'**Suivi indicatif.** {row["follow_up"]}')
    st.subheader("Affectations historiques")
    periods = list(dict.fromkeys(r["period"] for r in assignments))
    dams = list(dict.fromkeys(r["dam_name"] for r in assignments))
    lookup = {(r["dam_name"], r["period"]): r for r in assignments}
    z = [[lookup[(d, p)]["cluster_order"] if (d, p) in lookup else None for p in periods] for d in dams]
    text = [[CLUSTER_SHORT.get(v, "—") for v in row] for row in z]
    heatmap = go.Figure(go.Heatmap(x=periods, y=dams, z=z, text=text, texttemplate="%{text}", textfont=dict(color="white"),
                                  colorscale=[[0, "#832251"], [.3333, "#832251"], [.3334, "#ac1b65"],
                                              [.6666, "#ac1b65"], [.6667, "#582d57"], [1, "#582d57"]],
                                  zmin=.5, zmax=3.5, showscale=False, xgap=3, ygap=3,
                                  hovertemplate="%{y} · %{x}<br>%{text}<extra></extra>"))
    chart(heatmap, "cluster_matrix", height=285)
    st.subheader("Stabilité et comparaison")
    cards(("ARI entre graines", number(retained["seed_ari_min"], 3), "Minimum des partitions complètes"),
          ("ARI sans période", number(retained["period_ari_min"], 3), "Minimum au retrait d’une période"),
          ("ARI sans barrage", number(retained["dam_ari_min"], 3), "Minimum au retrait d’un barrage"))
    st.caption("L’ARI mesure l’accord entre partitions indépendamment de la numérotation des groupes. A utilise le taux, B l’écart historique, C les deux variables standardisées.")
    table([{"Configuration": r["configuration"], "k": r["k"], "Silhouette moyenne": round(r["silhouette_mean"], 4),
            "ARI min. graines": round(r["seed_ari_min"], 3), "ARI min. sans période": round(r["period_ari_min"], 3),
            "ARI min. sans barrage": round(r["dam_ari_min"], 3)} for r in comparison])
    callout("Limites scientifiques", f'{len(assignments)} observations historiques et une silhouette interne. '
            'Le regroupement décrit cet échantillon. Les groupes ne sont ni des prévisions ni des classes officielles de risque.')


def quality(api):
    hero("Qualité des données", "Suivre la complétude, retrouver les motifs de rejet et comprendre les trois couches de données.")
    data = api.get("quality")
    totals = data["totals"]
    reasons = {r["reason"]: r["count"] for r in data["rejection_reasons"]}
    cards(("Observations", totals["observations"], "Total Bronze"), ("Acceptées", totals["accepted"], "Règles Silver satisfaites"),
          ("Cellules vides", reasons.get("source_blank", 0), "Valeur absente dans le classeur"),
          ("Erreurs Excel", reasons.get("source_excel_error", 0), "Valeur en erreur dans la source"))
    st.subheader("Acceptation et rejet par période")
    periods = [r["period"] for r in data["by_period"]]
    figure = go.Figure()
    for col, title, color in (("accepted", "Acceptées", "#207956"), ("rejected", "Rejetées", "#b42335")):
        figure.add_bar(x=periods, y=[r[col] for r in data["by_period"]], name=title, marker_color=color,
                       hovertemplate="%{x} · %{y} observations")
    figure.update_layout(barmode="stack")
    chart(figure, "quality_periods", ylabel="Observations")
    st.subheader("Qualité par période et rubrique")
    section = st.selectbox("Rubrique", ["Toutes les rubriques", *SECTIONS.values()])
    selected = [r for r in data["by_period_section"] if section == "Toutes les rubriques" or SECTIONS.get(r["section"], r["section"]) == section]
    table([{"Période": r["period"], "Rubrique": SECTIONS.get(r["section"], r["section"]),
            "Observations": r["observations"], "Acceptées": r["accepted"], "Rejetées": r["rejected"],
            "Qualité (%)": round(r["quality_pct"], 2)} for r in selected])
    st.subheader("Motifs de rejet")
    table([{"Motif": REASONS.get(r["reason"], r["reason"]), "Nombre": r["count"]} for r in data["rejection_reasons"]])
    st.subheader("Architecture Bronze, Silver et Gold")
    pipeline()
    st.caption("Bronze conserve l’ingestion. Silver distingue acceptations, rejets et référence. Gold publie les indicateurs et tables analytiques.")


def monitoring(api, readiness):
    hero("Monitoring Big Data", "Distinguer l’état courant du streaming et les lots réellement traités lors du rejeu.")
    data = api.get("streaming/status", live=True)
    history = data["history"]
    labels = {"active": "Actif", "stopped": "Arrêté", "unknown": "État indéterminé"}
    st.subheader("État courant")
    cards(("Streaming", labels.get(data["current_state"], "État indéterminé"), "Selon le signal de vie du service"),
          ("Spark", "Disponible" if readiness["checks"]["spark"] else "Indisponible", "Contrôle de disponibilité"),
          ("Backend", "Disponible", "FastAPI répond au contrôle de disponibilité"))
    if data["last_heartbeat_utc"]:
        st.caption(f'Dernier signal de vie UTC · {data["last_heartbeat_utc"]}')
    st.subheader("Historique du rejeu")
    cards(("Micro-lots historiques", history["committed_micro_batches"], "Commits associés à des fichiers"),
          ("Lignes ingérées", history["parquet_rows"], "Mesure de la couche Bronze"))
    if history["batches"]:
        chart(go.Figure(go.Bar(x=[r["period"] for r in history["batches"]], y=[r["parquet_rows"] for r in history["batches"]],
                               marker_color=PINK, hovertemplate="%{x} · %{y} lignes<extra></extra>")),
              "micro_batches", height=235, ylabel="Lignes ingérées")
        table([{"Lot": r["batch_id"], "Période": r["period"], "Fichier": r["input_file"], "Lignes": r["parquet_rows"],
                "Ingestion (UTC)": r["ingested_at_utc"]} for r in history["batches"]])
    st.caption("Le backend expose les effectifs et les horodatages disponibles. Les durées des déclenchements ne figurent pas dans cette réponse.")
    st.subheader("Du classeur au dashboard")
    pipeline()
    callout("Checkpointing", "Spark conserve les offsets de lecture et les commits. En reprenant le même checkpoint, la requête poursuit à partir des lots déjà validés.")


def about(api):
    hero("À propos du projet", "Un projet d’ingénierie IA & Data sur l’énergie et l’eau au Maroc.")
    info = api.get("overview")["provenance"]
    st.subheader("Problématique et objectifs")
    st.write("Comment évolue la consommation électrique nationale et quelles situations historiques de remplissage méritent un suivi indicatif ?")
    st.write("Le projet relie la collecte officielle, la qualité des données, l’analyse Spark SQL et le clustering exploratoire dans un même processus décisionnel.")
    st.subheader("Source et licence")
    provenance(info)
    st.subheader("Architecture technique")
    pipeline()
    st.caption("Docker Desktop · PySpark · Structured Streaming · Spark SQL · MLlib · FastAPI · Streamlit · Plotly")
    st.subheader("Méthodologie et limites")
    st.markdown("""- Rejeu progressif des fichiers officiels préparés et conservation séparée de la référence historique.
- Validation des observations, agrégations SQL et comparaison des configurations K-means.
- Série historique courte et observations répétées sur quatre barrages. Le regroupement décrit les taux disponibles et n’établit pas de risque officiel ni de tendance actuelle.""")
    st.subheader("Équipe")
    st.write("**Aya Qabil et Loubna Rhoufal** · EMSI · IA & Data")


def main():
    st.set_page_config(page_title="SmartEnergy AI", page_icon="⚡", layout="wide", initial_sidebar_state="auto")
    st.markdown(f'<style>{Path(__file__).with_name("style.css").read_text(encoding="utf-8")}</style>', unsafe_allow_html=True)
    api = ApiClient()
    with st.sidebar:
        st.markdown('''<div class="brand"><div class="brand-mark" aria-hidden="true">ϟ</div><div>
<div class="brand-name">SmartEnergy AI</div><div class="brand-sub">Energy &amp; Water Intelligence</div></div></div>''', unsafe_allow_html=True)
        page = st.radio("Navigation", PAGES, key="page", label_visibility="collapsed")
        st.divider()
        if st.button("Actualiser les données", use_container_width=True):
            api.refresh()
        try:
            with st.spinner("Connexion au backend…"):
                readiness = api.ready()
            connected = readiness["status"] == "ready" and all(readiness["checks"].values())
        except BackendError as exc:
            connected, message = False, str(exc)
        else:
            message = "Le backend analytique n’est pas prêt. Réessayez dans un instant."
        st.markdown(f'<span class="status-pill {"ok" if connected else "bad"}">'
                    f'Backend {"disponible" if connected else "indisponible"}</span>', unsafe_allow_html=True)

    if connected:
        actions = dict(zip(PAGES, (overview, energy, water, intelligence, quality,
                                   lambda client: monitoring(client, readiness), about), strict=True))
        try:
            with st.spinner("Chargement des données officielles…"):
                actions[page](api)
        except BackendError as exc:
            st.error(str(exc))
    else:
        hero(page, "Tableau décisionnel SmartEnergy AI")
        st.error(message)
        st.caption("Utilisez « Actualiser les données » pour vérifier à nouveau la disponibilité du backend.")
    st.markdown('<footer class="footer">Aya Qabil et Loubna Rhoufal — EMSI — IA &amp; Data</footer>', unsafe_allow_html=True)


if __name__ == "__main__":
    main()

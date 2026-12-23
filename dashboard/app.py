"""PayTanja : tableau de bord des alertes de fraude en temps réel (T36, cahier B9.1).

  docker compose --profile dashboard up -d dashboard      puis http://localhost:8501

Question de l'écran : une fraude est-elle en cours maintenant, et sur quelle carte ?
- Bande d'indicateurs : alertes de la dernière minute (référence : moyenne des 15 minutes d'avant),
  alertes par règle sur la période choisie, latence médiane (objectif : 5 s).
- Vue principale : alertes par intervalle, une couleur par règle ; les 20 dernières alertes.
- Action : choisir une alerte (ou saisir un carte_id) affiche les 20 dernières transactions de la
  carte, lues dans Cassandra.
- En bas : la qualité mesurée des règles (gold.evaluation, T34) et les indicateurs de la veille.
Lecture seule partout. fraude_injectee n'est jamais lu : le tableau de bord ne voit que les alertes.

Écarts au skill dashboard-design (notés comme il le demande) :
- Thème sombre seul, figé (choix de l'équipe) : tokens sombres du skill, pas de bascule clair/sombre.
- Barres empilées sans coins arrondis : Altair arrondit chaque segment, pas seulement le sommet.
- Les quatre règles sont quatre entités : quatre teintes catégorielles (palette validée du skill
  dataviz, ordre fixe), et non une seule teinte. Aucune règle n'est en rouge : une alerte n'est pas
  un « problème » du système ; le chaud est réservé à la latence trop haute et au flux arrêté.
"""
import re
from datetime import datetime, timedelta, timezone

import altair as alt
import pandas as pd
import streamlit as st

from magasin import REGLES, Magasin, dans_periode, derniere_minute, dernieres, latence_mediane, par_intervalle, par_regle
from sources import TOPIC_ALERTES, Cassandra, Flux, lire_iceberg

NOMS = {"montant_anormal": "Montant", "rafale": "Rafale", "commercant_risque": "Commerçant",
        "voyage_impossible": "Voyage"}
COULEURS = {"montant_anormal": "#338ced", "rafale": "#e76624", "commercant_risque": "#00a888",
            "voyage_impossible": "#d28e05"}       # dataviz : slots 1 à 4 version sombre, validés sur #0b0b0d
AIDE = {
    "montant_anormal": "Montant > 10 × montant habituel de la carte (médiane, gold.moyenne_carte)",
    "rafale": "Plus de 5 paiements de la carte en 1 minute",
    "commercant_risque": "Paiement chez un des 5 commerçants surveillés",
    "voyage_impossible": "Deux villes trop éloignées en trop peu de temps (règle pas encore livrée)",
}
OBJECTIF_LATENCE_S = 5.0                       # streaming/README.md
EN_DIRECT_S = 10                               # flux « en direct » si un message est arrivé depuis 10 s
PERIODES = {"15 min": (timedelta(minutes=15), "30s"), "1 h": (timedelta(hours=1), "1min"),
            "24 h": (timedelta(hours=24), "15min"), "Tout": (None, None)}

STYLE = """
<style>
:root { --page:#0b0b0d; --card:#141417; --soft:#1c1c20; --ink:#f3f3f5; --ink-2:#c4c4ca; --muted:#8c8c95;
        --line:rgba(255,255,255,.08); --accent:#7b96ff; --warn:#f6b100; --live:#34c48b; }
.block-container { padding-top: 1.6rem; max-width: 100%; }
h1, h2, h3 { font-weight: 600; letter-spacing: -.01em; }
.entete { display:flex; align-items:center; gap:.6rem; flex-wrap:wrap; }
.entete .titre { font-size: 1.35rem; font-weight: 600; color: var(--ink); margin-right: .4rem; }
.pastille { display:inline-flex; align-items:center; gap:.4rem; padding:.18rem .62rem; border-radius:999px;
            background: var(--card); border:1px solid var(--line); font-size:13px; color: var(--ink-2);
            font-variant-numeric: tabular-nums; }
.pastille .point { width:7px; height:7px; border-radius:50%; background: var(--muted); }
.pastille.direct .point { background: var(--live); }
.pastille.alerte { background: rgba(246,177,0,.12); border-color: rgba(246,177,0,.35); color:#f6c64a; }
.pastille.alerte .point { background: var(--warn); }
.bande { display:grid; grid-template-columns: repeat(6, minmax(0,1fr)); gap:.75rem; margin:.4rem 0 .2rem; }
@media (max-width: 1100px) { .bande { grid-template-columns: repeat(3, minmax(0,1fr)); } }
@media (max-width: 640px) { .bande { grid-template-columns: repeat(2, minmax(0,1fr)); } }
.tuile { background: var(--card); border:1px solid var(--line); border-radius:12px; padding:.8rem .95rem .7rem;
         box-shadow: 0 1px 2px rgba(0,0,0,.04); position:relative; overflow:hidden; }
.tuile .nom { font-size:13px; color: var(--muted); display:flex; align-items:center; gap:.45rem; }
.tuile .carre { width:9px; height:9px; border-radius:2px; }
.tuile .valeur { font-size:1.75rem; font-weight:600; color: var(--ink); font-variant-numeric: tabular-nums;
                 line-height:1.25; margin-top:.15rem; }
.tuile .valeur .unite { font-size: .95rem; font-weight:500; color: var(--muted); margin-left:.15rem; }
.tuile .ref { font-size:13px; color: var(--muted); font-variant-numeric: tabular-nums; }
.tuile.probleme { background: rgba(201,138,0,.08); border-color: rgba(201,138,0,.35); }
.tuile.probleme .valeur { color: var(--warn); }
.tuile .part { position:absolute; left:0; bottom:0; height:3px; border-radius:0 3px 3px 0; }
.section { font-size: 15px; font-weight: 600; color: var(--ink); margin: .2rem 0 .1rem; display:flex;
           align-items:center; gap:.5rem; }
.vide { color: var(--muted); font-size: 14px; padding: 2.2rem 0; text-align:center; background: var(--card);
        border: 1px dashed rgba(0,0,0,.12); border-radius: 12px; }
</style>
"""


# --- formats (français : espace fine pour les milliers, virgule décimale) -------------------------
def entier(n) -> str:
    return "—" if n is None else f"{int(n):,}".replace(",", "\u202f")


def decimal(x, chiffres=1) -> str:
    return "—" if x is None or pd.isna(x) else f"{x:,.{chiffres}f}".replace(",", "\u202f").replace(".", ",")


def heure(t) -> str:
    return "—" if t is None or pd.isna(t) else pd.Timestamp(t).strftime("%H:%M:%S")


def pas_adapte(debut, fin) -> str:
    """Pour « Tout » : le plus petit pas qui donne au plus 120 barres."""
    duree = pd.Timestamp(fin) - pd.Timestamp(debut)
    for pas in ("1min", "5min", "15min", "1h", "6h", "1D"):
        if duree / pd.Timedelta(pas) <= 120:
            return pas
    return "7D"


# --- ressources partagées par tous les onglets du navigateur ---------------------------------------
@st.cache_resource
def flux() -> Flux:
    f = Flux(Magasin())
    f.demarrer()
    return f


@st.cache_resource
def cassandra() -> Cassandra:                  # une exception n'est pas mise en cache : on réessaie
    return Cassandra()


@st.cache_data(ttl=60, show_spinner=False)
def table_gold(nom: str) -> pd.DataFrame:
    return lire_iceberg(nom)


# --- morceaux de page ----------------------------------------------------------------------------
def pastille_flux(f: Flux, maintenant) -> str:
    m = f.magasin
    if f.erreur and m.derniere_tx_recue is None:
        return '<span class="pastille alerte" title="{}"><span class="point"></span>Kafka injoignable</span>'.format(f.erreur)
    if not f.alertes_rattrapees.is_set() or (f.en_retard["transactions"] or 0) > 0:
        reste = (f.en_retard["alertes"] or 0) + (f.en_retard["transactions"] or 0)
        return f'<span class="pastille" title="Relecture des topics depuis le début"><span class="point"></span>Chargement · {entier(reste)}</span>'
    dernier = max([t for t in (m.derniere_tx_recue, m.derniere_alerte_recue) if t], default=None)
    if dernier and (maintenant - dernier).total_seconds() <= EN_DIRECT_S:
        return (f'<span class="pastille direct" title="Transactions reçues ces 10 dernières secondes">'
                f'<span class="point"></span>En direct · {decimal(m.debit_tx_s())} tx/s</span>')
    titre = "Aucun message depuis {} UTC".format(heure(dernier)) if dernier else "Aucun message reçu"
    return f'<span class="pastille alerte" title="{titre}"><span class="point"></span>Flux arrêté</span>'


def tuile(nom, valeur, ref, couleur=None, part=None, aide="", probleme=False, unite="") -> str:
    carre = f'<span class="carre" style="background:{couleur}"></span>' if couleur else ""
    barre = (f'<div class="part" style="width:{part * 100:.1f}%;background:{couleur}"></div>'
             if couleur and part is not None else "")
    u = f'<span class="unite">{unite}</span>' if unite and valeur != "—" else ""
    return (f'<div class="tuile{" probleme" if probleme else ""}" title="{aide}"><div class="nom">{carre}{nom}</div>'
            f'<div class="valeur">{valeur}{u}</div><div class="ref">{ref}</div>{barre}</div>')


def bande(df, periode_df, maintenant) -> str:
    d = derniere_minute(df, maintenant)
    comptes = par_regle(periode_df)
    total = sum(comptes.values())
    latence = latence_mediane(df, maintenant)
    tuiles = [tuile("Dernière minute", entier(d["valeur"]), f"moy. 15 min {decimal(d['reference'])}",
                    aide="Alertes émises dans la dernière minute ; référence : moyenne par minute des 15 minutes d'avant")]
    for r in REGLES:
        part = comptes[r] / total if total else 0
        ref = f"{decimal(100 * part, 0)} % de la période" if total else "—"
        tuiles.append(tuile(NOMS[r], entier(comptes[r]), ref, COULEURS[r], part, AIDE[r]))
    tuiles.append(tuile("Latence médiane", decimal(latence), f"objectif {decimal(OBJECTIF_LATENCE_S, 0)} s",
                        aide="Heure de l'alerte moins heure de la transaction, médiane des 5 dernières minutes",
                        probleme=latence is not None and latence > OBJECTIF_LATENCE_S, unite=" s"))
    return f'<div class="bande">{"".join(tuiles)}</div>'


def graphique(df, debut, fin, pas):
    g = par_intervalle(df, debut, fin, pas)
    g["règle"] = g["regle"].map(NOMS)
    largeur = max(3, min(28, int(820 / max(g["debut"].nunique(), 1)) - 2))   # barre lisible, 2 px d'écart
    plusieurs_jours = g["debut"].max() - g["debut"].min() > pd.Timedelta(hours=20)
    format_axe = "%d/%m %Hh" if plusieurs_jours else "%H:%M"
    echelle = alt.Scale(domain=[NOMS[r] for r in REGLES], range=[COULEURS[r] for r in REGLES])
    return (alt.Chart(g).mark_bar(stroke="#0b0b0d", strokeWidth=1, size=largeur)
            .encode(x=alt.X("debut:T", title=None, axis=alt.Axis(format=format_axe, labelColor="#8c8c95",
                                                                 tickColor="transparent", domain=False, grid=False)),
                    y=alt.Y("sum(alertes):Q", title=None, axis=alt.Axis(labelColor="#8c8c95", gridColor="#232328",
                                                                        domain=False, ticks=False, tickMinStep=1,
                                                                        # 2 500 comme dans les tuiles, pas 2,500
                                                                        labelExpr="replace(format(datum.value, ','), regexp(',', 'g'), ' ')")),
                    color=alt.Color("règle:N", scale=echelle, sort=[NOMS[r] for r in REGLES],
                                    legend=alt.Legend(orient="top", title=None, labelColor="#c4c4ca", symbolType="square")),
                    order=alt.Order("ordre:Q"),
                    tooltip=[alt.Tooltip("debut:T", title="Début (UTC)", format="%d/%m %H:%M:%S"),
                             alt.Tooltip("règle:N"), alt.Tooltip("alertes:Q", title="Alertes")])
            .transform_calculate(ordre=" + ".join(f"(datum['règle'] == '{NOMS[r]}') * {i}" for i, r in enumerate(REGLES)))
            .properties(height=270)
            .configure_view(strokeWidth=0).configure(font="Inter, system-ui, sans-serif"))


def table_alertes(d: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "Heure (UTC)": d["timestamp_alerte"].dt.strftime("%H:%M:%S.%f").str[:-3],
        "Règle": d["regle"].map(NOMS), "tx_id": d["tx_id"], "Carte": d["carte_id"],
        "Montant (MAD)": d["montant"], "Ville": d["ville"], "Commerçant": d["commercant_id"],
        "Latence (s)": d["latence_s"]}).reset_index(drop=True)


def choisir_carte():
    """Une alerte choisie dans le tableau : sa carte va dans la recherche, puis la page se recharge."""
    choix = st.session_state.get(f"alertes_{st.session_state.get('n_table', 0)}")
    affichees = st.session_state.get("alertes_affichees")
    if choix and choix.selection.rows and affichees is not None:
        carte = affichees.iloc[choix.selection.rows[0]]["Carte"]
        if isinstance(carte, str):
            st.session_state["carte"] = carte
            st.session_state["carte_changee"] = True
    st.session_state["n_table"] = st.session_state.get("n_table", 0) + 1   # efface la sélection


@st.fragment(run_every=2)
def entete():
    f = flux()
    maintenant = datetime.now(timezone.utc)
    st.markdown(f'<div class="entete"><span class="titre">PayTanja · alertes de fraude</span>{pastille_flux(f, maintenant)}'
                f'<span class="pastille">{maintenant:%d/%m %H:%M:%S} UTC</span>'
                + (f'<span class="pastille alerte">topic {TOPIC_ALERTES}</span>' if TOPIC_ALERTES != "alertes" else "")
                + "</div>", unsafe_allow_html=True)


@st.fragment(run_every=2)
def direct(periode: str):
    f = flux()
    maintenant = datetime.now(timezone.utc)
    df = f.magasin.alertes()
    duree, pas = PERIODES[periode]
    debut = maintenant - duree if duree else None
    choisies = dans_periode(df, debut, maintenant)


    st.markdown(bande(df, choisies, maintenant), unsafe_allow_html=True)
    gauche, droite = st.columns([2, 1], gap="medium")
    with gauche:
        st.markdown(f'<div class="section">Alertes par intervalle <span class="pastille">{entier(len(choisies))}</span></div>',
                    unsafe_allow_html=True)
        if choisies.empty:
            dernier = df["timestamp_alerte"].max() if not df.empty else None
            st.markdown('<div class="vide">Aucune alerte sur cette période'
                        + (f" · dernière le {pd.Timestamp(dernier):%d/%m à %H:%M} UTC" if dernier is not None else "")
                        + "</div>", unsafe_allow_html=True)
        else:
            pas = pas or pas_adapte(choisies["timestamp_alerte"].min(), maintenant)
            st.altair_chart(graphique(df, debut, maintenant, pas), use_container_width=True)

        st.markdown('<div class="section">20 dernières alertes</div>', unsafe_allow_html=True)
        affichees = table_alertes(dernieres(df))
        st.session_state["alertes_affichees"] = affichees
        st.dataframe(affichees, hide_index=True, use_container_width=True, height=388,
                     key=f"alertes_{st.session_state.get('n_table', 0)}", on_select=choisir_carte,
                     selection_mode="single-row",
                     column_config={"Heure (UTC)": st.column_config.TextColumn(width=98),
                                    "Règle": st.column_config.TextColumn(width=92),
                                    "tx_id": st.column_config.TextColumn(width=122),
                                    "Carte": st.column_config.TextColumn(width=140),
                                    "Montant (MAD)": st.column_config.NumberColumn(format="%.2f", width=100),
                                    "Ville": st.column_config.TextColumn(width=86),
                                    "Commerçant": st.column_config.TextColumn(width=82),
                                    "Latence (s)": st.column_config.NumberColumn(
                                        format="%.2f", width=72, help="Heure de l'alerte moins heure de la transaction")})
    with droite:
        panneau_carte(f.magasin)

    if st.session_state.pop("carte_changee", False):
        st.rerun(scope="app")                 # la zone de saisie (hors fragment) affiche la carte choisie


def panneau_carte(magasin: Magasin):
    carte = (st.session_state.get("carte") or "").strip().lower()
    st.markdown('<div class="section">Carte</div>', unsafe_allow_html=True)
    if not carte:
        st.markdown('<div class="vide">Choisir une alerte ou saisir un carte_id</div>', unsafe_allow_html=True)
        return
    if not re.fullmatch(r"[0-9a-f]{16}", carte):
        st.markdown('<div class="vide">carte_id : 16 caractères hexadécimaux</div>', unsafe_allow_html=True)
        return
    try:
        lignes = cassandra().transactions_carte(carte)
    except Exception as e:
        st.markdown(f'<div class="vide" title="{e}">Cassandra injoignable</div>', unsafe_allow_html=True)
        return
    if not lignes:
        st.markdown('<div class="vide">Aucune transaction pour cette carte</div>', unsafe_allow_html=True)
        return
    alertes = magasin.alertes()
    regles = alertes.groupby("tx_id")["regle"].agg(lambda s: " · ".join(NOMS[r] for r in REGLES if r in set(s)))
    tx = pd.DataFrame(lignes)
    st.dataframe(pd.DataFrame({
        "Heure (UTC)": pd.to_datetime(tx["ts"], utc=True).dt.strftime("%d/%m %H:%M:%S"),
        "Montant (MAD)": tx["montant"].astype(float), "Ville": tx["ville"],
        "Alertes": tx["tx_id"].map(regles).fillna(""), "Commerçant": tx["commercant_id"], "tx_id": tx["tx_id"]}),
        hide_index=True, use_container_width=True, height=min(38 + 35 * len(tx), 740),
        column_config={"Heure (UTC)": st.column_config.TextColumn(width=112),
                       "Montant (MAD)": st.column_config.NumberColumn(format="%.2f", width=88),
                       "Ville": st.column_config.TextColumn(width=78),
                       "Alertes": st.column_config.TextColumn(width=110, help="Règles qui ont signalé ce paiement"),
                       "tx_id": st.column_config.TextColumn(width=125)})


def gold():
    gauche, droite = st.columns(2, gap="medium")
    with gauche:
        try:
            ev = table_gold("gold.evaluation")
        except Exception as e:
            st.markdown(f'<div class="section">Qualité des règles</div><div class="vide" title="{e}">gold.evaluation indisponible</div>',
                        unsafe_allow_html=True)
        else:
            dernier = ev[ev["debut"] == ev["debut"].max()].copy()
            debut, fin = pd.Timestamp(dernier["debut"].iloc[0]), pd.Timestamp(dernier["fin"].iloc[0])
            st.markdown(f'<div class="section">Qualité des règles <span class="pastille" title="Période évaluée (T34)">'
                        f'{debut:%d/%m %H:%M} → {fin:%H:%M} UTC</span></div>', unsafe_allow_html=True)
            dernier["ordre"] = dernier["regle"].map({r: i for i, r in enumerate(REGLES)})
            # Une règle sans alerte ni fraude (pas encore livrée) n'a rien à mesurer : pas de ligne vide.
            mesure = dernier["vrais_positifs"] + dernier["faux_positifs"] + dernier["faux_negatifs"] > 0
            dernier = dernier[mesure].sort_values("ordre")
            st.dataframe(pd.DataFrame({
                "Règle": dernier["regle"].map(NOMS),
                "VP": dernier["vrais_positifs"], "FP": dernier["faux_positifs"], "FN": dernier["faux_negatifs"],
                "Précision": dernier["precision"] * 100, "Rappel": dernier["rappel"] * 100,
                "Par incident": dernier["rappel_incident"].map(lambda x: "—" if pd.isna(x) else f"{100 * x:.1f} %")}),
                hide_index=True, use_container_width=True,
                column_config={
                    "Règle": st.column_config.TextColumn(width=95),
                    **{c: st.column_config.NumberColumn(width=56) for c in ("VP", "FP", "FN")},
                    "Précision": st.column_config.ProgressColumn(
                        format="%.1f %%", min_value=0, max_value=100, width=130,
                        help="Alertes justes / alertes de la règle"),
                    "Rappel": st.column_config.ProgressColumn(
                        format="%.1f %%", min_value=0, max_value=100, width=130,
                        help="Fraudes détectées / fraudes injectées de ce type"),
                    "Par incident": st.column_config.TextColumn(
                        width=95, help="Rappel de la rafale par incident : rafales détectées / rafales injectées")})
    with droite:
        try:
            kpi = table_gold("gold.kpi_jour_ville")
        except Exception as e:
            st.markdown(f'<div class="section">Veille par ville</div><div class="vide" title="{e}">gold.kpi_jour_ville indisponible</div>',
                        unsafe_allow_html=True)
        else:
            jour = kpi["jour"].max()
            k = kpi[kpi["jour"] == jour].sort_values("nb_transactions", ascending=False)
            st.markdown(f'<div class="section">Par ville <span class="pastille" title="Dernier jour publié dans gold.kpi_jour_ville">'
                        f'{pd.Timestamp(jour):%d/%m/%Y}</span></div>', unsafe_allow_html=True)
            st.dataframe(pd.DataFrame({
                "Ville": k["ville"], "Transactions": k["nb_transactions"], "Volume (MAD)": k["montant_total"].astype(float).round(),
                **{NOMS[r]: k[f"nb_alertes_{r}"] for r in REGLES}}), hide_index=True, use_container_width=True,
                column_config={"Ville": st.column_config.TextColumn(width=95),
                               "Transactions": st.column_config.NumberColumn(format="localized", width=95),
                               "Volume (MAD)": st.column_config.NumberColumn(
                                   format="localized", width=110, help="Somme des montants du jour"),
                               **{NOMS[r]: st.column_config.NumberColumn(width=92 if r == "commercant_risque" else 72,
                                                                         help=f"Alertes « {NOMS[r].lower()} » du jour")
                                  for r in REGLES}})


def main():
    st.set_page_config(page_title="PayTanja · alertes", page_icon="●", layout="wide")
    st.markdown(STYLE, unsafe_allow_html=True)
    if "carte" not in st.session_state and st.query_params.get("carte"):
        st.session_state["carte"] = st.query_params["carte"]     # lien direct : ...:8501/?carte=<carte_id>
    entete()
    gauche, droite = st.columns([2, 1], gap="medium", vertical_alignment="bottom")
    with gauche:
        defaut = st.query_params.get("periode", "1 h")                # lien direct : ...:8501/?periode=Tout
        defaut = defaut if defaut in PERIODES else "1 h"
        periode = st.segmented_control("Période", list(PERIODES), default=defaut, key="periode",
                                       label_visibility="collapsed") or defaut
    with droite:
        st.text_input("carte_id", key="carte", placeholder="carte_id (16 caractères hexadécimaux)",
                      label_visibility="collapsed")
    direct(periode)
    gold()


main()

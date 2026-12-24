"""PayTanja : supervision des fraudes en temps réel (T36, cahier B9.1).

  docker compose --profile dashboard up -d dashboard      puis http://localhost:8501

Lecteur : la personne qui supervise les paiements. Question : une fraude est-elle détectée en ce
moment, sur quelle carte, et peut-on faire confiance aux règles ?

Quatre onglets, un seul s'exécute à la fois (st.tabs avec état) :
- En direct (temps réel, Kafka) : 4 chiffres clés (montant anormal, rafale, latence médiane,
  doublons ignorés), alertes prioritaires par 30 s, dernières alertes prioritaires. Les alertes
  « commerçant surveillé » sont à part : nombreuses et peu précises (4,4 % mesurés en T34).
- Carte (temps réel, Cassandra) : 20 dernières transactions de la carte, et son montant habituel
  lu dans la couche Gold (la règle « montant anormal » compare à 10 fois ce montant).
- Bilan journalier (batch, gold.kpi_jour_ville) : un jour calculé par le DAG Airflow.
- Qualité des règles (batch, gold.evaluation) : précision et rappel mesurés en T34.
Lecture seule partout. fraude_injectee n'est jamais lu : l'écran ne voit que les alertes.

Écarts aux skills dashboard-design et dataviz (notés comme ils le demandent) :
- Thème clair figé, base gris neutre et blanc cassé, un seul accent bleu : choix de l'équipe.
- Couleurs des règles dans cette base : montant anormal en bleu (accent), rafale en bleu marine,
  voyage impossible en bleu clair, commerçant surveillé en gris (signal secondaire, contexte).
  Validateur dataviz : écart bleu / marine ΔE 25,6, daltonisme compris ; le marine et le gris
  sortent de la bande de clarté du validateur (voulu) ; le gris a un contraste < 3:1, d'où la
  légende et les tableaux à côté.
- Barres empilées sans coins arrondis : Altair arrondit chaque segment, pas seulement le sommet.
- Le chaud (orange foncé) est réservé à ce qui demande une action : latence au-dessus de 5 s,
  flux arrêté, Kafka injoignable.
"""
import html
import re
from datetime import datetime, timezone
from functools import partial

import altair as alt
import pandas as pd
import streamlit as st

from magasin import (REGLES, Magasin, dans_periode, dernieres, fenetre_active, par_intervalle, par_regle,
                     regles_actives)
from sources import TOPIC_ALERTES, Cassandra, Flux, lire_iceberg

NOMS = {"montant_anormal": "Montant anormal", "rafale": "Rafale", "commercant_risque": "Commerçant surveillé",
        "voyage_impossible": "Voyage impossible"}
COULEURS = {"montant_anormal": "#3e63dd", "rafale": "#1b2a5e", "voyage_impossible": "#8fa6ee",
            "commercant_risque": "#a3a9b5"}
PRIORITAIRES = ("montant_anormal", "rafale", "voyage_impossible")
TOUJOURS = ("montant_anormal", "rafale")        # les deux règles obligatoires, affichées même à 0
AIDE = {
    "montant_anormal": "Paiement supérieur à 10 fois le montant habituel de la carte "
                       "(médiane calculée chaque nuit dans la couche Gold).",
    "rafale": "Plus de 5 paiements de la même carte en une minute.",
    "commercant_risque": "Paiement chez l'un des 5 commerçants surveillés. Signal secondaire : "
                         "la plupart de ces paiements sont honnêtes.",
    "voyage_impossible": "Deux paiements de la même carte dans des villes trop éloignées pour le temps écoulé.",
}
VUES = ["En direct", "Carte", "Bilan journalier", "Qualité des règles"]
OBJECTIF_LATENCE_S = 5.0                       # streaming/README.md
EN_DIRECT_S = 10                               # flux « en direct » si un message est arrivé depuis 10 s
MOIS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre", "octobre",
        "novembre", "décembre"]
GRIS_TX = "#8b93a5"                            # transactions : entité neutre
MILLIERS = "replace(format(datum.value, ','), regexp(',', 'g'), ' ')"   # 2 500 et non 2,500

STYLE = """
<style>
:root { --page:#f5f6f8; --card:#ffffff; --soft:#eef0f4; --ink:#151a24; --ink-2:#3b4250; --muted:#687080;
        --line:#e3e6eb; --accent:#3e63dd; --grey:#a3a9b5; --warn:#b45309; --warn-bg:#fdf4ea; --live:#15803d; }
.block-container { padding: 1.3rem 2.4rem 2.5rem; max-width: 100%; }
.stTabs [data-baseweb="tab-list"] { gap: 2.2rem; border-bottom: 1px solid var(--line); }
[data-testid="stTab"] { padding: .55rem 0; }
[data-testid="stTab"] p, [data-testid="stTab"] [data-testid="stMarkdownContainer"] { font-size: 1.2rem !important; font-weight: 500; }
.entete { display:flex; justify-content:space-between; align-items:center; gap:1rem; flex-wrap:wrap; margin-bottom:.2rem; }
.marque .nom { font-size:1.65rem; font-weight:700; color:var(--ink); letter-spacing:-.01em; }
.marque .sous { font-size:1.1rem; color:var(--muted); margin-left:.7rem; }
.etat { display:flex; gap:.5rem; flex-wrap:wrap; }
.pastille { display:inline-flex; align-items:center; gap:.45rem; padding:.32rem .8rem; border-radius:999px;
            background:var(--card); border:1px solid var(--line); font-size:15px; color:var(--ink-2);
            font-variant-numeric:tabular-nums; white-space:nowrap; }
.pastille b { font-weight:600; color:var(--ink); }
.pastille .point { width:8px; height:8px; border-radius:50%; background:var(--grey); }
.pastille.direct .point { background:var(--live); box-shadow:0 0 0 3px rgba(21,128,61,.15); }
.pastille.alerte { background:var(--warn-bg); border-color:#f1d3b3; color:var(--warn); }
.pastille.alerte .point { background:var(--warn); }
.titre-vue { display:flex; align-items:center; justify-content:space-between; gap:1rem; flex-wrap:wrap; margin:.35rem 0 .9rem; }
.titre-vue .t { font-size:1.3rem; font-weight:600; color:var(--ink); }
.source { font-size:14px; color:var(--muted); background:var(--card); border:1px solid var(--line);
          border-radius:8px; padding:.28rem .7rem; }
.source b { color:var(--accent); font-weight:600; margin-right:.4rem; }
.grille { display:grid; grid-template-columns:repeat(var(--n,4), minmax(0,1fr)); gap:.8rem; margin-bottom:1rem; }
@media (max-width:1100px) { .grille { grid-template-columns:repeat(2, minmax(0,1fr)); } }
.tuile { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:.75rem 1.05rem .7rem;
         box-shadow:0 1px 2px rgba(16,24,40,.04); }
.tuile + .tuile { margin-top:0; }
.pile .tuile { margin-bottom:.7rem; padding:.6rem 1rem .55rem; }
.pile .tuile .valeur { font-size:1.75rem; margin:.15rem 0 .1rem; }
.tuile .nom { font-size:14.5px; color:var(--ink-2); display:flex; align-items:center; gap:.5rem; font-weight:500; }
.tuile .carre { width:10px; height:10px; border-radius:3px; flex:none; }
.tuile .valeur { font-size:2.1rem; font-weight:650; color:var(--ink); line-height:1.15; margin:.25rem 0 .15rem;
                 font-variant-numeric:tabular-nums; letter-spacing:-.015em; }
.tuile .valeur .unite { font-size:1.15rem; font-weight:500; color:var(--muted); margin-left:.25rem; }
.tuile .ref { font-size:14px; color:var(--muted); font-variant-numeric:tabular-nums; }
.tuile .ref.tenu { color:var(--live); font-weight:500; }
.tuile.probleme { background:var(--warn-bg); border-color:#f1d3b3; }
.tuile.probleme .valeur, .tuile.probleme .ref { color:var(--warn); }
.tuile.secondaire .valeur { font-size:1.9rem; color:var(--ink-2); }
.section { font-size:1.1rem; font-weight:600; color:var(--ink); margin:.2rem 0 .55rem; display:flex; align-items:center; gap:.6rem; }
.section .compte { font-size:14px; font-weight:500; color:var(--muted); background:var(--card); border:1px solid var(--line);
                   border-radius:999px; padding:.05rem .6rem; font-variant-numeric:tabular-nums; }
.vide { color:var(--muted); font-size:16px; padding:2.4rem 1rem; text-align:center; background:var(--card);
        border:1px dashed #d5d9e0; border-radius:12px; }
.regles { display:grid; grid-template-columns:repeat(var(--n,3), minmax(0,1fr)); gap:1rem; }
@media (max-width:1100px) { .regles { grid-template-columns:1fr; } }
.regle { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:.95rem 1.15rem .9rem;
         box-shadow:0 1px 2px rgba(16,24,40,.04); }
.regle .tete { display:flex; align-items:center; justify-content:space-between; gap:.5rem; }
.regle .tete .n { display:flex; align-items:center; gap:.55rem; font-size:1.12rem; font-weight:600; color:var(--ink); }
.regle .etiquette { font-size:13px; font-weight:500; color:var(--muted); background:var(--soft); padding:.15rem .6rem; border-radius:999px; }
.regle .duo { display:grid; grid-template-columns:1fr 1fr; gap:1.1rem; margin:.8rem 0 .8rem; }
.regle .grand { font-size:2rem; font-weight:650; color:var(--ink); line-height:1.1; font-variant-numeric:tabular-nums; }
.regle .lib { font-size:15px; color:var(--muted); margin:.2rem 0 .5rem; }
.regle .piste { height:6px; background:var(--soft); border-radius:3px; overflow:hidden; }
.regle .piste span { display:block; height:100%; background:var(--accent); border-radius:3px; }
.regle dl { display:grid; grid-template-columns:1fr auto; row-gap:.5rem; margin:0; padding-top:.85rem;
            border-top:1px solid var(--line); font-size:15.5px; }
.regle dt { color:var(--ink-2); }
.regle dd { margin:0; text-align:right; font-weight:600; color:var(--ink); font-variant-numeric:tabular-nums; }
.regle.secondaire .grand { color:var(--ink-2); }
.regle.secondaire .piste span { background:var(--grey); }
</style>
"""


# --- formats (français : espace fine pour les milliers, virgule décimale) -------------------------
def entier(n) -> str:
    return "—" if n is None or pd.isna(n) else f"{int(round(n)):,}".replace(",", "\u202f")


def decimal(x, chiffres=1) -> str:
    return "—" if x is None or pd.isna(x) else f"{x:,.{chiffres}f}".replace(",", "\u202f").replace(".", ",")


def pourcent(x) -> str:
    """0,9930 -> « 99,3 % » ; 1 -> « 100 % »."""
    if x is None or pd.isna(x):
        return "—"
    v = 100 * x
    return f"{decimal(v, 0 if abs(v - round(v)) < 0.05 else 1)} %"


def date_longue(t) -> str:
    t = pd.Timestamp(t)
    return f"{t.day} {MOIS[t.month - 1]} {t.year}"


def heure(t) -> str:
    return "—" if t is None or pd.isna(t) else pd.Timestamp(t).strftime("%H:%M:%S")


def sans_fuseau(serie: pd.Series) -> pd.Series:
    """Heures UTC sans fuseau pour Altair : le navigateur les affiche telles quelles, en UTC."""
    return pd.to_datetime(serie, utc=True).dt.tz_localize(None)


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


def evaluation_recente():
    """Dernière période de gold.evaluation, ou None si la table est illisible."""
    try:
        ev = table_gold("gold.evaluation")
    except Exception:
        return None
    return ev[ev["debut"] == ev["debut"].max()] if not ev.empty else None


# --- petits morceaux HTML ---------------------------------------------------------------------------
def titre_vue(titre: str, genre: str, detail: str) -> str:
    return (f'<div class="titre-vue"><span class="t">{titre}</span>'
            f'<span class="source"><b>{genre}</b>{detail}</span></div>')


def tuile(nom, valeur, ref="", couleur=None, aide="", classe="", unite="", classe_ref="") -> str:
    carre = f'<span class="carre" style="background:{couleur}"></span>' if couleur else ""
    u = f'<span class="unite">{unite}</span>' if unite and valeur != "—" else ""
    return (f'<div class="tuile {classe}" title="{html.escape(aide)}"><div class="nom">{carre}{nom}</div>'
            f'<div class="valeur">{valeur}{u}</div><div class="ref {classe_ref}">{ref}</div></div>')


def grille(tuiles) -> str:
    return f'<div class="grille" style="--n:{len(tuiles)}">{"".join(tuiles)}</div>'


def section(titre, compte=None, aide="") -> str:
    c = f'<span class="compte">{compte}</span>' if compte is not None else ""
    return f'<div class="section" title="{html.escape(aide)}">{titre}{c}</div>'


def vide(texte, aide="") -> str:
    return f'<div class="vide" title="{html.escape(aide)}">{texte}</div>'


def finir(graphique, hauteur):
    return (graphique.properties(height=hauteur)
            .configure(background="transparent", font="Source Sans Pro, sans-serif")
            .configure_view(strokeWidth=0)
            .configure_axis(labelColor="#687080", labelFontSize=14, gridColor="#e9ebef", domain=False,
                            ticks=False, labelPadding=6, title=None)
            .configure_legend(orient="top", title=None, labelColor="#3b4250", labelFontSize=15,
                              symbolType="square", symbolSize=140, columnPadding=18))


# --- sélection d'une carte (tableaux cliquables) ------------------------------------------------------
def choisir_ligne(nom: str, vers_onglet_carte: bool):
    """Une ligne choisie dans un tableau : sa carte devient la carte affichée."""
    n = st.session_state.get(f"n_{nom}", 0)
    choix = st.session_state.get(f"{nom}_{n}")
    lignes = st.session_state.get(f"{nom}_lignes")
    if choix and choix.selection.rows and lignes is not None:
        carte = lignes.iloc[choix.selection.rows[0]]["Carte"]
        if isinstance(carte, str) and carte:
            st.session_state["carte_choisie"] = carte
            st.session_state["saisie_carte"] = carte
            if vers_onglet_carte:
                st.session_state["vue"] = "Carte"
                st.session_state["aller_carte"] = True
    st.session_state[f"n_{nom}"] = n + 1              # nouvelle clé : la sélection est effacée


def tableau_cliquable(nom: str, donnees: pd.DataFrame, vers_onglet_carte: bool, **options):
    st.session_state[f"{nom}_lignes"] = donnees
    st.dataframe(donnees, hide_index=True, use_container_width=True, selection_mode="single-row",
                 key=f"{nom}_{st.session_state.get(f'n_{nom}', 0)}",
                 on_select=partial(choisir_ligne, nom, vers_onglet_carte), **options)


def texte_droite(largeur, aide=None):
    return st.column_config.TextColumn(width=largeur, alignment="right", help=aide)


# --- en-tête ------------------------------------------------------------------------------------------
def flux_actif(m: Magasin, maintenant) -> bool:
    """Un message (transaction ou alerte) est arrivé ces EN_DIRECT_S dernières secondes."""
    dernier = max([t for t in (m.derniere_tx_recue, m.derniere_alerte_recue) if t], default=None)
    return dernier is not None and (maintenant - dernier).total_seconds() <= EN_DIRECT_S


def pastille_flux(f: Flux, maintenant) -> str:
    m = f.magasin
    if f.erreur and m.derniere_tx_recue is None:
        return (f'<span class="pastille alerte" title="{html.escape(f.erreur)}"><span class="point"></span>'
                'Kafka injoignable</span>')
    if not f.alertes_rattrapees.is_set() or (f.en_retard["transactions"] or 0) > 0:
        reste = (f.en_retard["alertes"] or 0) + (f.en_retard["transactions"] or 0)
        return (f'<span class="pastille" title="Relecture des topics Kafka depuis le début, {entier(reste)} messages restants">'
                '<span class="point"></span>Chargement de l\'historique</span>')
    dernier = max([t for t in (m.derniere_tx_recue, m.derniere_alerte_recue) if t], default=None)
    if flux_actif(m, maintenant):
        return (f'<span class="pastille direct" title="Transactions reçues ces 10 dernières secondes">'
                f'<span class="point"></span>En direct <b>{decimal(m.debit_tx_s())} tx/s</b></span>')
    titre = f"Dernier message reçu à {heure(dernier)} UTC" if dernier else "Aucun message reçu"
    return f'<span class="pastille alerte" title="{titre}"><span class="point"></span>Flux arrêté</span>'


@st.fragment(run_every=2)
def entete():
    f = flux()
    maintenant = datetime.now(timezone.utc)
    demo = ('<span class="pastille alerte" title="Fausses alertes de démonstration (fausses_alertes.py)">'
            'Topic de démonstration</span>' if TOPIC_ALERTES != "alertes" else "")
    st.markdown(f'<div class="entete"><div class="marque"><span class="nom">PayTanja</span>'
                f'<span class="sous">Supervision des fraudes</span></div>'
                f'<div class="etat">{demo}{pastille_flux(f, maintenant)}'
                f'<span class="pastille">{maintenant:%d/%m/%Y %H:%M:%S} UTC</span></div></div>',
                unsafe_allow_html=True)


# --- onglet En direct (temps réel) --------------------------------------------------------------------
def graphique_direct(df, prio, debut, fin):
    g = par_intervalle(df, debut, fin, "30s")
    g = g[g["regle"].isin(prio)].copy()
    g["règle"] = g["regle"].map(NOMS)
    g["debut"] = sans_fuseau(g["debut"])
    g["fin"] = g["debut"] + pd.Timedelta(seconds=25)          # 5 s d'écart : barres séparées à toute largeur
    g["heure"] = g["debut"].dt.strftime("%H:%M:%S")
    g["ordre"] = g["regle"].map({r: i for i, r in enumerate(prio)})
    noms = [NOMS[r] for r in prio]
    domaine = [pd.Timestamp(debut).tz_convert(None).floor("30s").isoformat(),
               (pd.Timestamp(fin).tz_convert(None).floor("30s") + pd.Timedelta(seconds=30)).isoformat()]
    barres = (alt.Chart(g).mark_bar(stroke="#f5f6f8", strokeWidth=1)
              .encode(x=alt.X("debut:T", scale=alt.Scale(domain=domaine), axis=alt.Axis(format="%H:%M", grid=False)),
                      x2="fin:T",
                      y=alt.Y("sum(alertes):Q", axis=alt.Axis(tickMinStep=1, labelExpr=MILLIERS)),
                      color=alt.Color("règle:N", sort=noms,
                                      scale=alt.Scale(domain=noms, range=[COULEURS[r] for r in prio])),
                      order=alt.Order("ordre:Q"),
                      tooltip=[alt.Tooltip("heure:N", title="Début (UTC)"), alt.Tooltip("règle:N", title="Règle"),
                               alt.Tooltip("alertes:Q", title="Alertes")]))
    return finir(barres, 255)


def table_direct(d: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "Date et heure (UTC)": d["timestamp_alerte"].dt.strftime("%d/%m/%Y %H:%M:%S"),
        "Règle": d["regle"].map(NOMS),
        "Score": d["score"].map(lambda x: decimal(x, 1)),
        "Montant (MAD)": d["montant"].map(lambda x: decimal(x, 2)),
        "Ville": d["ville"].fillna("—"),
        "Commerçant": d["commercant_id"].fillna("—"),
        "Latence": d["latence_s"].map(lambda x: "—" if pd.isna(x) else f"{decimal(x, 2)} s"),
        "Carte": d["carte_id"]}).reset_index(drop=True)


@st.fragment(run_every=2)
def vue_direct():
    f = flux()
    m = f.magasin
    maintenant = datetime.now(timezone.utc)
    df = m.alertes()
    debut, fin, direct = fenetre_active(df, maintenant, flux_actif=flux_actif(m, maintenant))
    fen = dans_periode(df, debut, fin)
    actives = regles_actives(df)
    prio = [r for r in PRIORITAIRES if r in actives or r in TOUJOURS]      # graphique et tableau

    if direct:
        titre = "15 dernières minutes"
    else:
        titre = f"Dernière activité le {fin:%d/%m/%Y}, de {debut:%H:%M} à {fin:%H:%M} UTC"
    st.markdown(titre_vue(titre, "Temps réel", "Kafka et Spark Streaming"), unsafe_allow_html=True)

    # Ligne 1 : les quatre règles du contrat, toujours dans le même ordre (voyage impossible compris).
    comptes, totaux = par_regle(fen), par_regle(df)
    precision = None
    ev = evaluation_recente()
    if ev is not None:
        ligne = ev[ev["regle"] == "commercant_risque"]
        precision = ligne["precision"].iloc[0] if not ligne.empty else None

    def ref_regle(r):
        if not totaux[r]:
            return "aucune alerte reçue"
        if r == "commercant_risque" and precision is not None:
            return f"{entier(totaux[r])} au total, précision {pourcent(precision)}"
        return f"{entier(totaux[r])} au total"
    st.markdown(grille([tuile(NOMS[r], entier(comptes[r]), ref_regle(r), COULEURS[r], AIDE[r]) for r in REGLES]),
                unsafe_allow_html=True)

    gauche, droite = st.columns([2.4, 1], gap="large")
    with gauche:
        # Par défaut : montant anormal et rafale. « Toutes » ajoute « commerçant surveillé », en gris
        # au-dessus, pour que les alertes prioritaires restent posées sur l'axe.
        titre_g, choix_g = st.columns([3, 1.4], vertical_alignment="center")
        with choix_g:
            toutes = st.segmented_control("Règles du graphique", ["Prioritaires", "Toutes"], default="Prioritaires",
                                          key="graphique_regles", label_visibility="collapsed") == "Toutes"
        regles_g = prio + ["commercant_risque"] if toutes else prio
        dans_graphique = fen[fen["regle"].isin(regles_g)]
        with titre_g:
            st.markdown(section("Toutes les alertes par 30 secondes" if toutes else "Alertes prioritaires par 30 secondes",
                                entier(len(dans_graphique))), unsafe_allow_html=True)
        if dans_graphique.empty:
            st.markdown(vide("Aucune alerte sur la période" if toutes else "Aucune alerte prioritaire sur la période"),
                        unsafe_allow_html=True)
        else:
            st.altair_chart(graphique_direct(df, regles_g, debut, fin), use_container_width=True, theme=None)
    with droite:                              # les trois autres chiffres clés, l'un sous l'autre
        latences = fen["latence_s"].dropna()
        latence = float(latences.median()) if not latences.empty else None
        objectif = f"Objectif {decimal(OBJECTIF_LATENCE_S, 0)} s"
        aide_latence = "Heure de l'alerte moins heure de la transaction, médiane sur la période."
        if latence is None:
            t_latence = tuile("Latence médiane", "—", objectif, aide=aide_latence)
        else:
            tenu = latence <= OBJECTIF_LATENCE_S
            t_latence = tuile("Latence médiane", decimal(latence), f"{objectif} : {'tenu' if tenu else 'dépassé'}",
                              unite="s", classe="" if tenu else "probleme", classe_ref="tenu" if tenu else "",
                              aide=aide_latence)
        debit = f"{decimal(m.debit_tx_s())} tx/s en ce moment" if direct else "flux arrêté"
        st.markdown('<div class="pile">'
                    + tuile("Transactions analysées", entier(m.transactions_entre(debut, fin)), debit,
                            aide="Transactions de la période lues dans le topic transactions.")
                    + t_latence
                    + tuile("Doublons ignorés", entier(m.doublons), "comptés une seule fois",
                            aide="Alertes reçues plusieurs fois, par exemple après un redémarrage de Spark. "
                                 "Chaque couple transaction et règle n'est compté qu'une fois.")
                    + "</div>", unsafe_allow_html=True)

    recentes = dernieres(df[df["regle"].isin(prio)], 20)
    st.markdown(section("Dernières alertes prioritaires", aide="Choisir une ligne ouvre l'onglet Carte."),
                unsafe_allow_html=True)
    if recentes.empty:
        st.markdown(vide("Aucune alerte prioritaire reçue"), unsafe_allow_html=True)
    else:
        tableau_cliquable("alertes", table_direct(recentes), True, column_config={
            "Date et heure (UTC)": st.column_config.TextColumn(width=175),
            "Règle": st.column_config.TextColumn(width=140),
            "Score": texte_droite(60, "Score de l'alerte, entre 0 et 1 (contrat des alertes)"),
            "Montant (MAD)": texte_droite(120),
            "Ville": st.column_config.TextColumn(width=110),
            "Commerçant": st.column_config.TextColumn(width=105),
            "Latence": texte_droite(80, "Heure de l'alerte moins heure de la transaction"),
            "Carte": st.column_config.TextColumn(width=170, help="Identifiant pseudonymisé de la carte")})

    if st.session_state.pop("aller_carte", False):
        st.rerun(scope="app")                 # l'onglet Carte s'ouvre sur la carte choisie


# --- onglet Carte (temps réel, Cassandra) --------------------------------------------------------------
def montant_habituel(carte: str):
    """(médiane, date de calcul) de gold.moyenne_carte, ou (None, None)."""
    try:
        gold = table_gold("gold.moyenne_carte")
    except Exception:
        return None, None
    ligne = gold[gold["carte_id"] == carte]
    if ligne.empty:
        return None, None
    return float(ligne["moyenne_montant"].iloc[0]), ligne["date_calcul"].iloc[0]


def graphique_carte(tx: pd.DataFrame, seuil):
    tx = tx.sort_values("ts").reset_index(drop=True)
    tx["ordre"] = tx.index
    tx["quand"] = pd.to_datetime(tx["ts"], utc=True).dt.strftime("%d/%m %H:%M:%S")
    domaine = ["Montant anormal", "Rafale", "Sans alerte prioritaire"]
    tx["groupe"] = tx["alerte"].map(lambda a: "Montant anormal" if "Montant anormal" in a
                                    else "Rafale" if "Rafale" in a else "Sans alerte prioritaire")
    barres = (alt.Chart(tx).mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
              .encode(x=alt.X("ordre:O", axis=alt.Axis(labels=False, grid=False)),
                      y=alt.Y("montant:Q", axis=alt.Axis(labelExpr=MILLIERS)),
                      color=alt.Color("groupe:N", sort=domaine, scale=alt.Scale(
                          domain=domaine, range=[COULEURS["montant_anormal"], COULEURS["rafale"], "#c9ced8"])),
                      tooltip=[alt.Tooltip("quand:N", title="Date (UTC)"),
                               alt.Tooltip("montant:Q", title="Montant (MAD)", format=",.2f"),
                               alt.Tooltip("ville:N", title="Ville"), alt.Tooltip("alerte:N", title="Alerte")]))
    if seuil is None:
        return finir(barres, 185)
    ligne = pd.DataFrame({"seuil": [seuil], "texte": ["Seuil montant anormal"]})
    regle = alt.Chart(ligne).mark_rule(strokeDash=[6, 4], color="#3b4250", strokeWidth=1.5).encode(y="seuil:Q")
    texte = (alt.Chart(ligne).mark_text(align="left", dx=4, dy=-8, color="#3b4250", fontSize=14)
             .encode(y="seuil:Q", x=alt.value(0), text="texte:N"))
    return finir(barres + regle + texte, 185)


def cartes_signalees(df: pd.DataFrame) -> pd.DataFrame:
    prio = df[df["regle"].isin(PRIORITAIRES) & df["carte_id"].notna()].sort_values("timestamp_alerte")
    if prio.empty:
        return pd.DataFrame()
    g = prio.groupby("carte_id").agg(alertes=("regle", "size"), derniere=("timestamp_alerte", "max"),
                                     ville=("ville", "last"))
    g = g.sort_values(["alertes", "derniere"], ascending=False).head(8).reset_index()
    return pd.DataFrame({"Carte": g["carte_id"], "Alertes prioritaires": g["alertes"].map(entier),
                         "Dernière alerte (UTC)": g["derniere"].dt.strftime("%d/%m/%Y %H:%M:%S"),
                         "Ville": g["ville"].fillna("—")})


def effacer_carte():
    st.session_state["carte_choisie"] = ""
    st.session_state["saisie_carte"] = ""


def saisir_carte():
    st.session_state["carte_choisie"] = st.session_state.get("saisie_carte", "").strip().lower()


@st.fragment(run_every=3)
def vue_carte():
    st.markdown(titre_vue("Carte", "Temps réel", "Cassandra, et montant habituel de la couche Gold"),
                unsafe_allow_html=True)
    if "saisie_carte" not in st.session_state:
        st.session_state["saisie_carte"] = st.session_state.get("carte_choisie", "")
    champ, bouton, _ = st.columns([2, 0.7, 3], vertical_alignment="center")
    with champ:
        st.text_input("Carte", key="saisie_carte", placeholder="Rechercher une carte",
                      label_visibility="collapsed", on_change=saisir_carte)
    carte = (st.session_state.get("carte_choisie") or "").strip().lower()
    with bouton:
        if carte:
            st.button("Toutes les cartes", on_click=effacer_carte, type="tertiary")

    alertes = flux().magasin.alertes()
    if not carte:
        liste = cartes_signalees(alertes)
        st.markdown(section("Cartes les plus signalées", aide="Choisir une ligne affiche la carte."),
                    unsafe_allow_html=True)
        if liste.empty:
            st.markdown(vide("Aucune alerte prioritaire reçue"), unsafe_allow_html=True)
        else:
            tableau_cliquable("cartes", liste, False, column_config={
                "Carte": st.column_config.TextColumn(width=200),
                "Alertes prioritaires": texte_droite(150),
                "Dernière alerte (UTC)": st.column_config.TextColumn(width=190),
                "Ville": st.column_config.TextColumn(width=130)})
        return

    lignes = None
    if re.fullmatch(r"[0-9a-f]{16}", carte):
        try:
            lignes = cassandra().transactions_carte(carte)
        except Exception as e:
            st.markdown(vide("Cassandra injoignable", str(e)), unsafe_allow_html=True)
            return
    if not lignes:
        st.markdown(vide("Carte introuvable"), unsafe_allow_html=True)
        return

    regles_tx = alertes.groupby("tx_id")["regle"].agg(lambda s: ", ".join(NOMS[r] for r in REGLES if r in set(s)))
    tx = pd.DataFrame(lignes)
    tx["montant"] = tx["montant"].astype(float)
    tx["alerte"] = tx["tx_id"].map(regles_tx).fillna("")
    habituel, calcule = montant_habituel(carte)
    seuil = 10 * habituel if habituel is not None else None
    sur_carte = par_regle(alertes[alertes["carte_id"] == carte])
    detail = ", ".join(f"{NOMS[r]} {entier(sur_carte[r])}" for r in PRIORITAIRES if sur_carte[r])
    st.markdown(grille([
        tuile("Montant habituel", decimal(habituel, 2), f"médiane, calcul du {pd.Timestamp(calcule):%d/%m/%Y}"
              if habituel is not None else "pas encore calculé", unite="MAD",
              aide="Médiane des montants de la carte, calculée chaque nuit par le batch (gold.moyenne_carte)."),
        tuile("Seuil montant anormal", decimal(seuil, 2), "10 fois le montant habituel", unite="MAD",
              aide="Un paiement au-dessus de ce seuil déclenche l'alerte « montant anormal »."),
        tuile("Alertes prioritaires", entier(sum(sur_carte[r] for r in PRIORITAIRES)), detail or "aucune",
              aide="Alertes montant anormal, rafale et voyage impossible reçues pour cette carte."),
        tuile("Dernière ville", tx.sort_values("ts")["ville"].iloc[-1], f"{entier(len(tx))} transactions affichées",
              aide="Ville de la transaction la plus récente."),
    ]), unsafe_allow_html=True)

    st.markdown(section("20 dernières transactions", aide="De la plus ancienne à la plus récente."),
                unsafe_allow_html=True)
    st.altair_chart(graphique_carte(tx, seuil), use_container_width=True, theme=None)
    st.dataframe(pd.DataFrame({
        "Date et heure (UTC)": pd.to_datetime(tx["ts"], utc=True).dt.strftime("%d/%m/%Y %H:%M:%S"),
        "Montant (MAD)": tx["montant"].map(lambda x: decimal(x, 2)), "Ville": tx["ville"],
        "Commerçant": tx["commercant_id"], "Alerte": tx["alerte"]}),
        hide_index=True, use_container_width=True,
        column_config={"Date et heure (UTC)": st.column_config.TextColumn(width=200),
                       "Montant (MAD)": texte_droite(150), "Ville": st.column_config.TextColumn(width=150),
                       "Commerçant": st.column_config.TextColumn(width=150),
                       "Alerte": st.column_config.TextColumn(help="Règles qui ont signalé ce paiement")})


# --- onglet Bilan journalier (batch) ------------------------------------------------------------------
def barres_villes(donnees: pd.DataFrame, valeur: str, couleur=None, couleurs=None):
    """Barres horizontales par ville, valeur écrite au bout de la barre."""
    if couleurs is None:
        donnees = donnees.assign(texte=donnees[valeur].map(entier))
        barres = (alt.Chart(donnees).mark_bar(color=couleur, cornerRadiusEnd=3, size=19)
                  .encode(y=alt.Y("ville:N", sort="-x", axis=alt.Axis(labelFontSize=15, labelColor="#3b4250")),
                          x=alt.X(f"{valeur}:Q", axis=None),
                          tooltip=[alt.Tooltip("ville:N", title="Ville"), alt.Tooltip("texte:N", title="Transactions")]))
        texte = barres.mark_text(align="left", dx=6, fontSize=14, color="#3b4250").encode(text="texte:N")
        return finir(barres + texte, 205)
    noms = list(couleurs)
    totaux = donnees.groupby("ville")[valeur].sum().rename("total").reset_index()
    totaux["texte"] = totaux["total"].map(entier)
    ordre = totaux.sort_values("total", ascending=False)["ville"].tolist()
    barres = (alt.Chart(donnees).mark_bar(size=19, stroke="#f5f6f8", strokeWidth=1)
              .encode(y=alt.Y("ville:N", sort=ordre, axis=alt.Axis(labelFontSize=15, labelColor="#3b4250")),
                      x=alt.X(f"sum({valeur}):Q", axis=None),
                      color=alt.Color("règle:N", sort=noms, scale=alt.Scale(domain=noms, range=list(couleurs.values()))),
                      order=alt.Order("ordre:Q"),
                      tooltip=[alt.Tooltip("ville:N", title="Ville"), alt.Tooltip("règle:N", title="Règle"),
                               alt.Tooltip(f"{valeur}:Q", title="Alertes")]))
    texte = (alt.Chart(totaux).mark_text(align="left", dx=6, fontSize=14, color="#3b4250")
             .encode(y=alt.Y("ville:N", sort=ordre), x="total:Q", text="texte:N"))
    return finir(barres + texte, 205)


def vue_bilan():
    try:
        kpi = table_gold("gold.kpi_jour_ville")
    except Exception as e:
        st.markdown(titre_vue("Bilan journalier", "Batch", "Couche Gold, calcul quotidien par Airflow")
                    + vide("Couche Gold indisponible", str(e)), unsafe_allow_html=True)
        return
    titre = st.empty()
    jours = sorted(kpi["jour"].unique(), reverse=True)
    libelles = {pd.Timestamp(j).strftime("%d/%m/%Y"): j for j in jours}
    choix = st.segmented_control("Jour", list(libelles), default=list(libelles)[0], key="jour_bilan",
                                 label_visibility="collapsed") or list(libelles)[0]
    jour = libelles[choix]
    titre.markdown(titre_vue(f"Bilan du {date_longue(jour)}", "Batch", "Couche Gold, calcul quotidien par Airflow"),
                   unsafe_allow_html=True)

    k = kpi[kpi["jour"] == jour].copy()
    k["volume"] = k["montant_total"].astype(float)
    nb_tx, volume = int(k["nb_transactions"].sum()), float(k["volume"].sum())
    prio = [r for r in PRIORITAIRES if r in TOUJOURS or k[f"nb_alertes_{r}"].sum() > 0]
    alertes_prio = {r: int(k[f"nb_alertes_{r}"].sum()) for r in prio}
    try:
        rejets = table_gold("silver.rejets")
        nb_rejets = int((rejets["jour"].astype(str) == str(jour)).sum())
    except Exception:
        nb_rejets = None
    st.markdown(grille([
        tuile("Transactions", entier(nb_tx), f"{len(k)} villes", aide="Transactions du jour retenues dans Silver."),
        tuile("Volume", entier(volume), f"panier moyen {decimal(volume / nb_tx, 2)} MAD" if nb_tx else "—", unite="MAD",
              aide="Somme des montants du jour."),
        tuile("Alertes prioritaires", entier(sum(alertes_prio.values())),
              ", ".join(f"{NOMS[r]} {entier(n)}" for r, n in alertes_prio.items()),
              aide="Alertes du jour ingérées dans la couche Bronze puis agrégées dans Gold."),
        tuile("Rejets du contrôle qualité", entier(nb_rejets), "lignes écartées de Silver",
              aide="Lignes refusées par le contrôle qualité du DAG (silver.rejets)."),
    ]), unsafe_allow_html=True)

    gauche, droite = st.columns(2, gap="large")
    with gauche:
        st.markdown(section("Transactions par ville"), unsafe_allow_html=True)
        st.altair_chart(barres_villes(k, "nb_transactions", couleur=GRIS_TX), use_container_width=True, theme=None)
    with droite:
        st.markdown(section("Alertes prioritaires par ville"), unsafe_allow_html=True)
        if sum(alertes_prio.values()) == 0:
            st.markdown(vide("Aucune alerte prioritaire ce jour",
                             "Les règles temps réel ne tournaient pas ce jour-là."), unsafe_allow_html=True)
        else:
            longues = pd.concat([pd.DataFrame({"ville": k["ville"], "règle": NOMS[r], "ordre": i,
                                               "alertes": k[f"nb_alertes_{r}"]}) for i, r in enumerate(prio)])
            st.altair_chart(barres_villes(longues, "alertes", couleurs={NOMS[r]: COULEURS[r] for r in prio}),
                            use_container_width=True, theme=None)

    k = k.sort_values("nb_transactions", ascending=False)
    colonnes = {"Ville": k["ville"], "Transactions": k["nb_transactions"].map(entier),
                "Volume (MAD)": k["volume"].map(entier)}
    regles_jour = prio + (["commercant_risque"] if k["nb_alertes_commercant_risque"].sum() > 0 else [])
    colonnes.update({NOMS[r]: k[f"nb_alertes_{r}"].map(entier) for r in regles_jour})
    st.markdown(section("Détail par ville"), unsafe_allow_html=True)
    st.dataframe(pd.DataFrame(colonnes), hide_index=True, use_container_width=True,
                 column_config={"Ville": st.column_config.TextColumn(width=140),
                                **{c: texte_droite(150, AIDE.get(r)) for c, r in
                                   [("Transactions", None), ("Volume (MAD)", None)]
                                   + [(NOMS[r], r) for r in regles_jour]}})


# --- onglet Qualité des règles (batch) ----------------------------------------------------------------
def carte_regle(ligne) -> str:
    r = ligne["regle"]
    secondaire = r == "commercant_risque"
    etiquette = '<span class="etiquette">Signal secondaire</span>' if secondaire else ""
    def mesure(valeur, libelle, aide):
        largeur = 0 if pd.isna(valeur) else 100 * valeur
        return (f'<div title="{html.escape(aide)}"><div class="grand">{pourcent(valeur)}</div><div class="lib">{libelle}</div>'
                f'<div class="piste"><span style="width:{largeur:.1f}%"></span></div></div>')
    lignes = [("Alertes émises", entier(ligne["nb_alertes"])),
              ("Fraudes détectées", entier(ligne["vrais_positifs"])),
              ("Fausses alertes", entier(ligne["faux_positifs"])),
              ("Fraudes manquées", entier(ligne["faux_negatifs"]))]
    if not pd.isna(ligne.get("nb_incidents")):
        lignes.append(("Rafales repérées", f'{entier(ligne["incidents_detectes"])} sur {entier(ligne["nb_incidents"])}'))
    dl = "".join(f"<dt>{a}</dt><dd>{b}</dd>" for a, b in lignes)
    return (f'<div class="regle{" secondaire" if secondaire else ""}" title="{html.escape(AIDE[r])}">'
            f'<div class="tete"><span class="n"><span class="carre" style="width:11px;height:11px;border-radius:3px;'
            f'background:{COULEURS[r]};display:inline-block"></span>{NOMS[r]}</span>{etiquette}</div>'
            f'<div class="duo">{mesure(ligne["precision"], "Précision", "Part des alertes qui sont de vraies fraudes.")}'
            f'{mesure(ligne["rappel"], "Rappel", "Part des fraudes injectées qui ont été détectées.")}</div>'
            f'<dl>{dl}</dl></div>')


def vue_qualite():
    ev = evaluation_recente()
    if ev is None:
        st.markdown(titre_vue("Qualité des règles", "Batch", "Couche Gold, évaluation des règles")
                    + vide("Évaluation indisponible"), unsafe_allow_html=True)
        return
    debut, fin = pd.Timestamp(ev["debut"].iloc[0]), pd.Timestamp(ev["fin"].iloc[0])
    titre = f"Mesure du {date_longue(debut)}, de {debut:%H:%M} à {fin:%H:%M} UTC"
    ordre = {r: i for i, r in enumerate(PRIORITAIRES + ("commercant_risque",))}
    mesurees = ev[ev["vrais_positifs"] + ev["faux_positifs"] + ev["faux_negatifs"] > 0].copy()
    mesurees = mesurees.assign(o=mesurees["regle"].map(ordre)).sort_values("o")
    cartes = "".join(carte_regle(l) for _, l in mesurees.iterrows())
    st.markdown(titre_vue(titre, "Batch", "Couche Gold, évaluation des règles")
                + f'<div class="regles" style="--n:{len(mesurees)}">{cartes}</div>', unsafe_allow_html=True)


# --- page -----------------------------------------------------------------------------------------------
def main():
    st.set_page_config(page_title="PayTanja, supervision des fraudes", page_icon="●", layout="wide")
    st.markdown(STYLE, unsafe_allow_html=True)
    if "carte_choisie" not in st.session_state:
        st.session_state["carte_choisie"] = (st.query_params.get("carte") or "").strip().lower()
    entete()
    onglets = st.tabs(VUES, key="vue", on_change="rerun", bind="query-params")
    for onglet, vue in zip(onglets, (vue_direct, vue_carte, vue_bilan, vue_qualite)):
        with onglet:
            if onglet.open:
                vue()


main()

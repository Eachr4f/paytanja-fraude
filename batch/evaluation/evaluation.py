"""Évaluation des règles : précision et rappel de chaque règle sur une période (T34, cahier B6).

  spark-submit /opt/paytanja/batch/evaluation/evaluation.py --debut 2026-12-22T16:00:00 --fin 2026-12-22T17:00:00

Compare la réponse attendue (fraude_injectee, dans Silver) aux alertes reçues (bronze.alertes),
transaction par transaction, en les reliant par tx_id. C'est le SEUL code du projet qui lit
fraude_injectee pour un calcul.

- Précision = alertes justes / alertes de la règle      (« quand la règle sonne, a-t-elle raison ? »)
- Rappel    = fraudes détectées / fraudes de ce type    (« la règle voit-elle les fraudes ? »)

Période : bornes en UTC, sur l'heure de la transaction. Elle doit être comprise dans le temps où
les règles tournaient : sinon, les fraudes émises quand les règles étaient arrêtées passent pour des
fraudes manquées et le rappel est faussement bas.

Résultat : affiché, et écrit dans gold.evaluation (une ligne par règle et par période ; relancer
la même période remplace ses lignes, les autres périodes sont gardées).
"""
import argparse
from datetime import datetime, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

SILVER = "lakehouse.silver.transactions"
BRONZE = "lakehouse.bronze.transactions"
ALERTES = "lakehouse.bronze.alertes"
EVALUATION = "lakehouse.gold.evaluation"
REGLES = ["montant_anormal", "rafale", "commercant_risque", "voyage_impossible"]   # contrats/alerte.md
# Le générateur émet les 7 transactions d'une rafale à 5 s d'intervalle. Plus de 30 s sans
# transaction « rafale » sur la carte : c'est un autre incident.
ECART_INCIDENT_S = 30
# Marge de lecture autour de la période, pour voir en entier une rafale commencée juste avant.
MARGE = timedelta(minutes=2)


def ts(moment: datetime):
    """Littéral timestamp en UTC (la session Spark est en UTC, spark-defaults.conf)."""
    return F.to_timestamp(F.lit(moment.strftime("%Y-%m-%d %H:%M:%S.%f")))


def transactions(spark: SparkSession, debut: datetime, fin: datetime) -> DataFrame:
    """Transactions de Silver entre debut et fin (inclus)."""
    return (spark.table(SILVER)
            .where(F.col("jour").between(F.lit(debut.date()), F.lit(fin.date())))   # partitions lues
            .where(F.col("timestamp").between(ts(debut), ts(fin))))


def alertes_par_transaction(spark: SparkSession, debut: datetime) -> DataFrame:
    """Une ligne par tx_id alerté, une colonne booléenne par règle. Doublons ignorés."""
    # Une alerte arrive après sa transaction : les partitions plus anciennes que debut sont inutiles.
    alertes = (spark.table(ALERTES).where(F.col("ingested_at") >= ts(debut))
               .select("tx_id", "regle").dropDuplicates())
    return (alertes.groupBy("tx_id").pivot("regle", REGLES).count()
            .select("tx_id", *[F.col(r).isNotNull().alias(f"a_{r}") for r in REGLES]))


def base(spark: SparkSession, debut: datetime, fin: datetime) -> DataFrame:
    """Chaque transaction de la période, sa vraie étiquette et les règles qui ont sonné."""
    return (transactions(spark, debut, fin)
            .select("tx_id", "carte_id", "timestamp", "fraude_injectee")
            .join(alertes_par_transaction(spark, debut), "tx_id", "left")
            .na.fill(False, [f"a_{r}" for r in REGLES]))


def ratio(numerateur, denominateur):
    """Division protégée : null (et non une erreur) quand le dénominateur vaut 0."""
    return F.when(denominateur > 0, numerateur / denominateur)


def compter(condition):
    return F.sum(F.when(condition, 1).otherwise(0))


def par_transaction(b: DataFrame) -> DataFrame:
    """VP, FP, FN, précision et rappel de chaque règle, au niveau de la transaction."""
    fraude = F.col("fraude_injectee")
    lignes = []
    for r in REGLES:
        alerte = F.col(f"a_{r}")
        lignes.append(b.agg(
            F.lit(r).alias("regle"),
            compter(alerte).alias("nb_alertes"),
            compter(alerte & (fraude == r)).alias("vrais_positifs"),
            compter(alerte & (fraude != r)).alias("faux_positifs"),
            compter(~alerte & (fraude == r)).alias("faux_negatifs"),
            # Précision « large » : l'alerte tombe sur une fraude, même d'un autre type.
            compter(alerte & (fraude != "aucune")).alias("alertes_sur_fraude")))
    resultat = lignes[0]
    for ligne in lignes[1:]:
        resultat = resultat.unionByName(ligne)
    vp, fp, fn = F.col("vrais_positifs"), F.col("faux_positifs"), F.col("faux_negatifs")
    return (resultat
            .withColumn("precision", ratio(vp, vp + fp))
            .withColumn("rappel", ratio(vp, vp + fn))
            .withColumn("precision_large", ratio(F.col("alertes_sur_fraude"), F.col("nb_alertes")))
            .drop("alertes_sur_fraude"))


def numeroter_incidents(rafales: DataFrame) -> DataFrame:
    """Ajoute `incident` (numéro par carte) aux transactions marquées `rafale` :
    plus de ECART_INCIDENT_S secondes depuis la précédente, c'est une nouvelle rafale."""
    carte = Window.partitionBy("carte_id").orderBy("timestamp", "tx_id")
    ecart = F.col("timestamp").cast("double") - F.lag("timestamp").over(carte).cast("double")
    nouveau = F.when(ecart.isNull() | (ecart > ECART_INCIDENT_S), 1).otherwise(0)
    return rafales.withColumn("incident", F.sum(nouveau).over(carte.rowsBetween(Window.unboundedPreceding, 0)))


def incidents_rafale(spark: SparkSession, debut: datetime, fin: datetime) -> DataFrame:
    """Une ligne par rafale injectée qui commence dans la période : détectée ou non.

    Une rafale compte 7 transactions marquées `rafale`, mais la règle n'alerte qu'à partir de
    la 6e : le rappel par transaction est bas par construction. Ici, une rafale est détectée si
    au moins une de ses transactions a reçu une alerte `rafale`.
    """
    # Lecture élargie : une rafale qui commence juste avant debut est vue en entier, puis écartée.
    b = base(spark, debut - MARGE, fin + MARGE).where(F.col("fraude_injectee") == "rafale")
    return (numeroter_incidents(b).groupBy("carte_id", "incident")
            .agg(F.min("timestamp").alias("debut_incident"), F.count("*").alias("nb_tx"),
                 F.max(F.col("a_rafale").cast("int")).alias("detecte"))
            .where(F.col("debut_incident").between(ts(debut), ts(fin))))


def evaluer(spark: SparkSession, debut: datetime, fin: datetime) -> DataFrame:
    """Le tableau d'évaluation : une ligne par règle."""
    resultat = par_transaction(base(spark, debut, fin).localCheckpoint())   # lue une fois par règle
    inc = incidents_rafale(spark, debut, fin).agg(
        F.count("*").alias("nb_incidents"), F.coalesce(F.sum("detecte"), F.lit(0)).alias("incidents_detectes"))
    inc = inc.withColumn("rappel_incident", ratio(F.col("incidents_detectes"), F.col("nb_incidents")))
    est_rafale = F.col("regle") == "rafale"
    return (resultat.crossJoin(inc)
            .select(ts(debut).alias("debut"), ts(fin).alias("fin"), "regle",
                    *[F.col(c).cast("bigint").alias(c)
                      for c in ("nb_alertes", "vrais_positifs", "faux_positifs", "faux_negatifs")],
                    "precision", "rappel", "precision_large",
                    # Le niveau incident n'a de sens que pour la rafale (les autres fraudes = 1 transaction).
                    *[F.when(est_rafale, F.col(c)).alias(c)
                      for c in ("nb_incidents", "incidents_detectes", "rappel_incident")],
                    F.current_timestamp().alias("calcule_le")))


def verifier_silver(spark: SparkSession, debut: datetime, fin: datetime) -> dict:
    """Silver doit être à jour : sinon les transactions absentes fausseraient les chiffres."""
    silver = transactions(spark, debut, fin).count()
    if silver == 0:
        raise ValueError(f"Aucune transaction dans Silver entre {debut} et {fin} : lancer le DAG "
                         "(bronze_vers_silver) pour ce jour, ou vérifier la période.")
    bronze = (spark.table(BRONZE).where(F.col("ingested_at") >= ts(debut))
              .where(F.try_to_timestamp("timestamp").between(ts(debut), ts(fin)))
              .select("tx_id").distinct().count())
    return {"transactions dans Silver": silver, "transactions dans Bronze": bronze}


def ecrire(spark: SparkSession, resultat: DataFrame, debut: datetime, fin: datetime):
    """Remplace les lignes de cette période, garde les autres, en un seul snapshot Iceberg."""
    meme_periode = (F.col("debut") == ts(debut)) & (F.col("fin") == ts(fin))
    autres = spark.table(EVALUATION).where(~meme_periode)
    # localCheckpoint : on réécrit la table qu'on vient de lire.
    autres.unionByName(resultat).localCheckpoint().writeTo(EVALUATION).overwrite(F.lit(True))


def pourcentage(valeur) -> str:
    return "—" if valeur is None else f"{100 * valeur:.1f} %"


def afficher(lignes, controles: dict, debut: datetime, fin: datetime):
    print(f"\nÉvaluation du {debut} au {fin} (UTC)")
    for cle, valeur in controles.items():
        print(f"  {cle} : {valeur}")
    print(f"\n{'règle':18} {'alertes':>8} {'VP':>6} {'FP':>6} {'FN':>6} {'précision':>10} {'rappel':>8} {'préc. large':>12}")
    for l in lignes:
        print(f"{l.regle:18} {l.nb_alertes:>8} {l.vrais_positifs:>6} {l.faux_positifs:>6} {l.faux_negatifs:>6} "
              f"{pourcentage(l.precision):>10} {pourcentage(l.rappel):>8} {pourcentage(l.precision_large):>12}")
        if l.regle == "rafale":
            print(f"{'  par incident':18} {l.nb_incidents} rafales injectées, {l.incidents_detectes} détectées : "
                  f"rappel {pourcentage(l.rappel_incident)}")


def lire_moment(texte: str) -> datetime:
    return datetime.fromisoformat(texte.replace("Z", ""))


def main():
    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parametres.add_argument("--debut", required=True, type=lire_moment, help="AAAA-MM-JJTHH:MM:SS (UTC)")
    parametres.add_argument("--fin", required=True, type=lire_moment, help="AAAA-MM-JJTHH:MM:SS (UTC)")
    args = parametres.parse_args()
    if args.fin <= args.debut:
        parametres.error("--fin doit être après --debut")
    spark = SparkSession.builder.appName("paytanja-evaluation").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    controles = verifier_silver(spark, args.debut, args.fin)
    resultat = evaluer(spark, args.debut, args.fin).localCheckpoint()
    ecrire(spark, resultat, args.debut, args.fin)
    afficher(sorted(resultat.collect(), key=lambda l: REGLES.index(l.regle)), controles, args.debut, args.fin)
    if controles["transactions dans Bronze"] != controles["transactions dans Silver"]:
        print("\nATTENTION : Bronze et Silver diffèrent sur la période. Relancer bronze_vers_silver "
              "pour ce jour si des transactions sont arrivées après le dernier traitement.")
    spark.stop()


if __name__ == "__main__":
    main()

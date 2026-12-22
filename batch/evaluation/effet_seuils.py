"""Effet des seuils (T35) : que donneraient les règles avec d'autres seuils, sur la même période ?

  spark-submit /opt/paytanja/batch/evaluation/effet_seuils.py --debut 2026-12-22T15:35:00 --fin 2026-12-22T16:20:00

Les règles d'Achraf ne sont pas relancées : leur condition est recalculée sur Silver, pour plusieurs
seuils, avec les mêmes données que l'évaluation (T34).
- Montant anormal : montant > seuil x moyenne de la carte dans gold.moyenne_carte.
- Rafale : plus de `seuil` transactions de la carte dans la minute qui finit à la transaction.
  Approximation : la vraie règle compte dans des fenêtres d'une minute qui avancent de 10 s ; ici,
  la minute glissante finit exactement à chaque transaction.
Lecture seule : rien n'est écrit. Comme l'évaluation, ce script lit fraude_injectee (réponse attendue).
"""
import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from evaluation import MARGE, compter, lire_moment, numeroter_incidents, ratio, transactions, ts

MOYENNE = "lakehouse.gold.moyenne_carte"
SEUILS_MONTANT = [3, 5, 8, 10, 12, 15]       # règle actuelle : 10
SEUILS_RAFALE = [3, 4, 5, 6, 7]              # règle actuelle : 5


def simuler_montant(spark: SparkSession, debut, fin) -> DataFrame:
    """Une ligne par seuil : alertes, VP, FP, FN, précision, rappel."""
    tx = (transactions(spark, debut, fin).select("tx_id", "carte_id", "montant", "fraude_injectee")
          .join(spark.table(MOYENNE).select("carte_id", "moyenne_montant"), "carte_id", "left"))
    fraude = F.col("fraude_injectee") == "montant_anormal"
    lignes = []
    for seuil in SEUILS_MONTANT:
        # Carte absente de Gold : moyenne nulle, donc jamais d'alerte (contrat).
        alerte = F.coalesce(F.col("montant") > seuil * F.col("moyenne_montant"), F.lit(False))
        lignes.append(tx.agg(F.lit(seuil).alias("seuil"), compter(alerte).alias("alertes"),
                             compter(alerte & fraude).alias("vp"), compter(alerte & ~fraude).alias("fp"),
                             compter(~alerte & fraude).alias("fn")))
    return _ratios(lignes)


def minute_par_transaction(spark: SparkSession, debut, fin) -> DataFrame:
    """Pour chaque transaction : nombre de transactions de la carte dans la minute qui finit à elle,
    et présence d'une transaction de rafale injectée dans cette minute."""
    tx = transactions(spark, debut - MARGE, fin + MARGE).select("tx_id", "carte_id", "timestamp", "fraude_injectee")
    minute = (Window.partitionBy("carte_id").orderBy(F.unix_millis("timestamp"))
              .rangeBetween(-60_000, 0))
    return (tx.withColumn("nb_minute", F.count("*").over(minute))
            .withColumn("rafale_recente", F.max((F.col("fraude_injectee") == "rafale").cast("int")).over(minute)))


def simuler_rafale(spark: SparkSession, debut, fin) -> DataFrame:
    """Une ligne par seuil : alertes, VP, FP, fausses alertes sur carte calme, rappels."""
    tx = minute_par_transaction(spark, debut, fin).localCheckpoint()
    periode = tx.where(F.col("timestamp").between(ts(debut), ts(fin)))
    # Pic de chaque rafale injectée : le plus grand nombre de transactions dans une minute.
    incidents = (numeroter_incidents(tx.where(F.col("fraude_injectee") == "rafale"))
                 .groupBy("carte_id", "incident")
                 .agg(F.min("timestamp").alias("debut_incident"), F.max("nb_minute").alias("pic"))
                 .where(F.col("debut_incident").between(ts(debut), ts(fin))))
    fraude = F.col("fraude_injectee") == "rafale"
    lignes = []
    for seuil in SEUILS_RAFALE:
        alerte = F.col("nb_minute") > seuil
        par_tx = periode.agg(F.lit(seuil).alias("seuil"), compter(alerte).alias("alertes"),
                             compter(alerte & fraude).alias("vp"), compter(alerte & ~fraude).alias("fp"),
                             compter(~alerte & fraude).alias("fn"),
                             # Vraie fausse alerte : aucune rafale injectée sur la carte dans la minute.
                             compter(alerte & (F.col("rafale_recente") == 0)).alias("fp_carte_calme"))
        par_incident = incidents.agg(F.count("*").alias("incidents"),
                                     F.coalesce(compter(F.col("pic") > seuil), F.lit(0)).alias("incidents_detectes"))
        lignes.append(par_tx.crossJoin(par_incident))
    return _ratios(lignes).withColumn("rappel_incident", ratio(F.col("incidents_detectes"), F.col("incidents")))


def _ratios(lignes: list) -> DataFrame:
    resultat = lignes[0]
    for ligne in lignes[1:]:
        resultat = resultat.unionByName(ligne)
    vp, fp, fn = F.col("vp"), F.col("fp"), F.col("fn")
    return resultat.withColumn("precision", ratio(vp, vp + fp)).withColumn("rappel", ratio(vp, vp + fn))


def pct(valeur) -> str:
    return "—" if valeur is None else f"{100 * valeur:.1f} %"


def main():
    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parametres.add_argument("--debut", required=True, type=lire_moment, help="AAAA-MM-JJTHH:MM:SS (UTC)")
    parametres.add_argument("--fin", required=True, type=lire_moment, help="AAAA-MM-JJTHH:MM:SS (UTC)")
    args = parametres.parse_args()
    spark = SparkSession.builder.appName("paytanja-effet-seuils").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    gold = spark.table(MOYENNE).agg(F.count("*").alias("cartes"), F.max("date_calcul").alias("date")).first()
    print(f"\nEffet des seuils du {args.debut} au {args.fin} (UTC), Gold : {gold.cartes} cartes au {gold.date}")

    print(f"\nMontant anormal : montant > seuil x moyenne\n{'seuil':>6} {'alertes':>8} {'VP':>5} {'FP':>6} {'FN':>5} {'précision':>10} {'rappel':>8}")
    for l in sorted(simuler_montant(spark, args.debut, args.fin).collect(), key=lambda l: l.seuil):
        print(f"{'x' + str(l.seuil):>6} {l.alertes:>8} {l.vp:>5} {l.fp:>6} {l.fn:>5} {pct(l.precision):>10} {pct(l.rappel):>8}")

    print(f"\nRafale : plus de `seuil` transactions dans la minute\n{'seuil':>6} {'alertes':>8} {'VP':>5} {'FP':>6} "
          f"{'FP calme':>9} {'précision':>10} {'rappel tx':>10} {'incidents':>12} {'rappel inc.':>12}")
    for l in sorted(simuler_rafale(spark, args.debut, args.fin).collect(), key=lambda l: l.seuil):
        print(f"{l.seuil:>6} {l.alertes:>8} {l.vp:>5} {l.fp:>6} {l.fp_carte_calme:>9} {pct(l.precision):>10} "
              f"{pct(l.rappel):>10} {str(l.incidents_detectes) + '/' + str(l.incidents):>12} {pct(l.rappel_incident):>12}")
    spark.stop()


if __name__ == "__main__":
    main()

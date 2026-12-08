"""Vérification de l'infrastructure Spark (T05).

Usage, depuis un conteneur spark ou airflow :
    spark-submit /opt/paytanja/infra/scripts/verifier_spark.py iceberg
    spark-submit /opt/paytanja/infra/scripts/verifier_spark.py kafka <topic>

- iceberg : crée la table lakehouse.verif.infra si besoin, y fusionne 3 lignes avec un MERGE
  (relancer ne crée pas de doublon) puis affiche son contenu. Lancé depuis les deux conteneurs,
  il prouve qu'ils partagent le même entrepôt.
- kafka : lit en batch tous les messages du topic indiqué et affiche leur nombre et leurs partitions.
"""
import socket
import sys

from pyspark.sql import SparkSession, functions as F


def verifier_iceberg(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.verif")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.verif.infra (
            tx_id string, montant double, ecrit_par string, ecrit_a timestamp
        ) USING iceberg
    """)
    source = spark.createDataFrame(
        [("T-000000000001", 100.0), ("T-000000000002", 250.5), ("T-000000000003", 4500.0)],
        "tx_id string, montant double",
    ).withColumn("ecrit_par", F.lit(socket.gethostname())).withColumn("ecrit_a", F.current_timestamp())
    source.createOrReplaceTempView("source")
    spark.sql("""
        MERGE INTO lakehouse.verif.infra t
        USING source s ON t.tx_id = s.tx_id
        WHEN NOT MATCHED THEN INSERT *
    """)
    table = spark.table("lakehouse.verif.infra")
    table.orderBy("tx_id").show(truncate=False)
    nb, nb_distinct = table.count(), table.select("tx_id").distinct().count()
    snapshots = spark.sql("SELECT count(*) FROM lakehouse.verif.infra.snapshots").first()[0]
    print(f"VERIF ICEBERG : {nb} lignes, {nb_distinct} tx_id distincts, {snapshots} snapshot(s)")
    if nb != 3 or nb_distinct != 3:
        raise SystemExit("ECHEC : doublons ou lignes manquantes")
    print("VERIF ICEBERG OK")


def verifier_kafka(spark, topic):
    df = (spark.read.format("kafka")
          .option("kafka.bootstrap.servers", "broker1:9092,broker2:9092,broker3:9092")
          .option("subscribe", topic)
          .option("startingOffsets", "earliest")
          .load())
    df.groupBy("partition").count().orderBy("partition").show()
    df.select(F.col("key").cast("string"), F.col("value").cast("string")).show(5, truncate=False)
    print(f"VERIF KAFKA : {df.count()} messages lus dans '{topic}'")
    print("VERIF KAFKA OK")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "iceberg"
    spark = SparkSession.builder.appName(f"verif-{mode}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print("Spark", spark.version, "| catalogue par défaut :", spark.conf.get("spark.sql.defaultCatalog"))
    if mode == "iceberg":
        verifier_iceberg(spark)
    elif mode == "kafka":
        verifier_kafka(spark, sys.argv[2])
    else:
        raise SystemExit(f"mode inconnu : {mode}")
    spark.stop()

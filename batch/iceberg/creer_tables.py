"""Crée les tables Iceberg Bronze, Silver et Gold (T13, cahier B1), définies dans tables.sql.

  docker compose exec spark spark-submit /opt/paytanja/batch/iceberg/creer_tables.py
Idempotent : relancer ne modifie ni les tables existantes ni leurs données. Pour changer une
colonne d'une table déjà créée, il faut donc un ALTER TABLE (tables.sql ne s'applique plus).
"""
from pathlib import Path

from pyspark.sql import SparkSession

DDL = Path(__file__).resolve().parent / "tables.sql"
TABLES = ("bronze.transactions", "bronze.alertes", "silver.transactions", "silver.rejets",
          "gold.kpi_jour_ville", "gold.moyenne_carte", "gold.evaluation")


def instructions(sql: str) -> list:
    """Découpe le fichier SQL en instructions, sans les lignes de commentaire."""
    lignes = (ligne for ligne in sql.splitlines() if not ligne.strip().startswith("--"))
    return [i.strip() for i in "\n".join(lignes).split(";") if i.strip()]


def creer_tables(spark: SparkSession):
    for instruction in instructions(DDL.read_text(encoding="utf-8")):
        spark.sql(instruction)


def main():
    spark = SparkSession.builder.appName("paytanja-creer-tables").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    creer_tables(spark)
    for nom in TABLES:
        table = spark.table(f"lakehouse.{nom}")
        print(f"{nom:22} {table.count():>8} lignes | {', '.join(table.columns)}")
    print(f"{len(TABLES)} tables prêtes.")
    spark.stop()


if __name__ == "__main__":
    main()

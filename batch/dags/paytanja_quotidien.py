"""DAG quotidien PayTanja : Bronze -> Silver (T26), contrôle qualité bloquant (T27), Silver -> Gold (T28).

Chaque nuit à 01:00 UTC, traite le jour précédent. Pour traiter un autre jour, lancer le DAG à la
main (bouton « Trigger ») avec le paramètre `jour` (AAAA-MM-JJ).
Si le contrôle qualité échoue, silver_vers_gold n'est pas lancée : Gold garde la version de la veille.
"""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

JOBS = "/opt/paytanja/batch/jobs"
# Jour traité : le paramètre s'il est fourni, sinon la veille du lancement.
JOUR = ("{{ params.jour if params.jour else "
        "(dag_run.run_after - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}")

with DAG(
    dag_id="paytanja_quotidien",
    description="Bronze -> Silver -> contrôle qualité -> Gold, pour un jour",
    schedule="0 1 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,               # pas de rattrapage automatique des jours manqués
    max_active_runs=1,           # deux exécutions ne doivent pas écrire en même temps
    is_paused_upon_creation=False,
    params={"jour": Param(None, type=["null", "string"], format="date",
                          description="Jour à traiter (AAAA-MM-JJ). Vide : la veille.")},
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    doc_md=__doc__,
    tags=["paytanja", "batch"],
) as dag:
    bronze_vers_silver = BashOperator(
        task_id="bronze_vers_silver",
        bash_command=f"spark-submit --conf spark.ui.enabled=false {JOBS}/bronze_vers_silver.py --jour {JOUR}",
    )
    controle_qualite = BashOperator(
        task_id="controle_qualite",
        bash_command=f"spark-submit --conf spark.ui.enabled=false {JOBS}/controle_qualite.py --jour {JOUR}",
        retries=0,   # des données fausses le restent : relancer ne servirait à rien
    )

    silver_vers_gold = BashOperator(
        task_id="silver_vers_gold",
        bash_command=f"spark-submit --conf spark.ui.enabled=false {JOBS}/silver_vers_gold.py --jour {JOUR}",
    )

    bronze_vers_silver >> controle_qualite >> silver_vers_gold

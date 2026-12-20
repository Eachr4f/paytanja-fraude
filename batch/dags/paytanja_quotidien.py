"""DAG quotidien PayTanja (T26) : Bronze -> Silver pour la veille.

Chaque nuit à 01:00 UTC, traite le jour précédent. Pour traiter un autre jour, lancer le DAG à la
main (bouton « Trigger ») avec le paramètre `jour` (AAAA-MM-JJ).
Suite prévue : contrôle qualité (T27) puis Silver -> Gold (T28), dans ce même DAG.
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
    description="Bronze -> Silver (puis qualité et Gold) pour un jour",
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

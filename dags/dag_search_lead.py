"""
DAG 3 : etl_search_lead
But : recherche ponctuelle par SIREN, nom ou code NAF
Déclenchement : manuel ou via API FastAPI
Airflow 2.8.1 — TaskFlow API

Exemple de déclenchement via API :
POST /api/v1/dags/etl_search_lead/dagRuns
{
  "conf": {
    "query": "société exemple",
    "siren": "123456789",          // optionnel
    "activite_principale": "62.01Z" // optionnel
  }
}
"""
import logging
from datetime import datetime

from airflow.decorators import dag, task

import sys
sys.path.insert(0, "/opt/airflow/ETL_pipeline")

logger = logging.getLogger(__name__)


@dag(
    dag_id="etl_search_lead",
    start_date=datetime(2026, 1, 1),
    schedule=None,                    # déclenché manuellement ou via API
    catchup=False,
    max_active_runs=3,                # autoriser plusieurs recherches simultanées
    tags=["etl", "search", "on-demand"],
    doc_md="""
    ## ETL Search Lead
    Recherche ponctuelle d'une entreprise ou d'un secteur.

    **Paramètres conf attendus :**
    - `query` (str) : terme de recherche libre (nom, SIREN)
    - `siren` (str, optionnel) : SIREN précis
    - `activite_principale` (str, optionnel) : code NAF (ex: "62.01Z")
    """,
)
def etl_search_lead():

    @task(task_id="validate_query")
    def validate_query(**context) -> dict:
        conf = context.get("dag_run").conf or {}
        query        = conf.get("query")
        siren        = conf.get("siren")
        activite_naf = conf.get("activite_principale")

        if not any([query, siren, activite_naf]):
            raise ValueError(
                "Paramètre manquant : fournir au moins 'query', 'siren' ou 'activite_principale' dans conf"
            )

        logger.info(f"[SEARCH] Requête validée — query={query} | siren={siren} | naf={activite_naf}")
        return {
            "query":        query,
            "siren":        siren,
            "activite_naf": activite_naf,
        }

    @task(task_id="search_datagouv_by_query")
    def search_datagouv_by_query(query_params: dict) -> dict:
        from scrapers.dataGouv import DataGouvService
        query        = query_params["query"]
        siren        = query_params["siren"]
        activite_naf = query_params["activite_naf"]

        # Construire le filtre selon les paramètres disponibles
        if siren:
            filtres = [{"q": siren}]
        elif query:
            filtres = [{"q": query}]
        elif activite_naf:
            filtres = [{"etat_administratif": "A", "activite_principale": activite_naf}]
        else:
            filtres = []

        if not filtres:
            return {"records": [], "count": 0}

        raw = DataGouvService().source_scraping(filtre=filtres)
        logger.info(f"[SEARCH] {len(raw)} résultats trouvés")
        return {"records": raw, "count": len(raw)}

    @task(task_id="transform_search_result")
    def transform_search_result(search_result: dict) -> dict:
        from transforms.datagouv_transform import transform_datagouv
        if not search_result["records"]:
            logger.info("[SEARCH TRANSFORM] Aucun résultat à transformer")
            return {"records": [], "count": 0}
        transformed = transform_datagouv(search_result["records"])
        return {"records": transformed, "count": len(transformed)}

    @task(task_id="load_raw")
    def load_raw(transform_result: dict, **context) -> dict:
        from db.crud import bulk_insert_raw
        if not transform_result["records"]:
            return {"run_id": context["run_id"], "inserted": 0}
        run_id   = context["run_id"]
        inserted = bulk_insert_raw(transform_result["records"], run_id)
        return {"run_id": run_id, "inserted": inserted}

    @task(task_id="clean_dedup")
    def clean_dedup(load_result: dict) -> dict:
        from db.crud import upsert_clean_from_raw_datagouv, merge_siren_duplicates
        run_id   = load_result["run_id"]
        upserted = upsert_clean_from_raw_datagouv(run_id)
        merge_siren_duplicates()
        return {"run_id": run_id, "upserted": upserted}

    @task(task_id="upsert_clean")
    def upsert_clean(dedup_result: dict, search_result: dict) -> dict:
        logger.info(
            f"[SEARCH UPSERT] run={dedup_result['run_id']} | "
            f"trouvés={search_result['count']} | upsertés={dedup_result['upserted']}"
        )
        return {
            "found":    search_result["count"],
            "upserted": dedup_result["upserted"],
        }

    @task(task_id="report")
    def report(result: dict, query_params: dict) -> None:
        logger.info("=" * 60)
        logger.info("[SEARCH RAPPORT]")
        logger.info(f"  Requête  : {query_params}")
        logger.info(f"  Trouvés  : {result['found']}")
        logger.info(f"  En base  : {result['upserted']}")
        logger.info("=" * 60)

    @task(task_id="cleanup")
    def cleanup(report_done) -> None:
        logger.info("[SEARCH CLEANUP] Recherche terminée")

    # ─────────────────────────────────────────────
    # ORCHESTRATION
    # ─────────────────────────────────────────────
    qp     = validate_query()
    sr     = search_datagouv_by_query(qp)
    tr     = transform_search_result(sr)
    lr     = load_raw(tr)
    dd     = clean_dedup(lr)
    up     = upsert_clean(dd, sr)
    rp     = report(up, qp)
    cleanup(rp)


etl_search_lead()

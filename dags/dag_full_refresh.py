"""
DAG 1 : etl_full_refresh
But : chargement initial complet BOAMP + DataGouv
Déclenchement : manuel uniquement
Airflow 2.8.1 — TaskFlow API
"""
import os
import logging
from datetime import datetime

from airflow.decorators import dag, task, task_group
from airflow.utils.dates import days_ago

import sys
sys.path.insert(0, "/opt/airflow/ETL_pipeline")

logger = logging.getLogger(__name__)

BOAMP_CODES   = ["186", "14", "453", "463", "454", "163"]
DATAGOUV_NAF  = ["62.01Z", "62.02A", "62.02B", "63.11Z"]


# =============================================================================
# DAG
# =============================================================================

@dag(
    dag_id="etl_full_refresh",
    start_date=datetime(2026, 1, 1),
    schedule=None,                    # manuel uniquement
    catchup=False,
    max_active_runs=1,
    tags=["etl", "full", "boamp", "datagouv"],
    doc_md="""
    ## ETL Full Refresh
    Chargement initial complet depuis BOAMP et DataGouv.
    Lance les deux branches en parallèle, puis fusionne et nettoie.
    **Déclencher manuellement depuis l'UI Airflow.**
    """,
)
def etl_full_refresh():

    # ─────────────────────────────────────────────
    # BOAMP BRANCH
    # ─────────────────────────────────────────────

    @task_group(group_id="boamp_pipeline")
    def boamp_pipeline():

        @task(task_id="boamp_full_extract")
        def boamp_full_extract(**context) -> dict:
            from scrapers.boamp import BoampService
            aujourdhui  = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
            codes_fmt   = ",".join([f'"{c}"' for c in BOAMP_CODES])
            filtre      = (
                f'descripteur_code IN ({codes_fmt})'
                f' AND datelimitereponse >= "{aujourdhui}"'
            )
            raw = BoampService().source_scraping(filtre=filtre)
            logger.info(f"[BOAMP FULL] {len(raw)} avis extraits")
            return {"records": raw, "count": len(raw), "watermark": aujourdhui}

        @task(task_id="boamp_transform")
        def boamp_transform(extract_result: dict) -> dict:
            from transforms.boamp_transform import transform_boamp
            transformed = transform_boamp(extract_result["records"])
            return {"records": transformed, "count": len(transformed)}

        @task(task_id="boamp_load_raw")
        def boamp_load_raw(transform_result: dict, **context) -> dict:
            from db.crud import bulk_insert_raw
            run_id   = context["run_id"]
            inserted = bulk_insert_raw(transform_result["records"], run_id)
            return {"run_id": run_id, "inserted": inserted}

        @task(task_id="boamp_clean_dedup")
        def boamp_clean_dedup(load_result: dict) -> dict:
            from db.crud import upsert_clean_from_raw_boamp, merge_siren_duplicates
            run_id  = load_result["run_id"]
            upserted = upsert_clean_from_raw_boamp(run_id)
            merge_siren_duplicates()
            return {"run_id": run_id, "upserted": upserted}

        @task(task_id="boamp_load_clean")
        def boamp_load_clean(dedup_result: dict, extract_result: dict) -> dict:
            from db.crud import update_sync_state
            update_sync_state(
                source     = "BOAMP",
                run_id     = dedup_result["run_id"],
                last_sync  = datetime.now(),
                nb_raw     = extract_result["count"],
                nb_clean   = dedup_result["upserted"],
            )
            return {
                "source":    "BOAMP",
                "raw":       extract_result["count"],
                "clean":     dedup_result["upserted"],
                "watermark": extract_result["watermark"],
            }

        ext  = boamp_full_extract()
        tr   = boamp_transform(ext)
        lr   = boamp_load_raw(tr)
        dd   = boamp_clean_dedup(lr)
        lc   = boamp_load_clean(dd, ext)
        return lc

    # ─────────────────────────────────────────────
    # DATAGOUV BRANCH
    # ─────────────────────────────────────────────

    @task_group(group_id="datagouv_pipeline")
    def datagouv_pipeline():

        @task(task_id="datagouv_full_extract")
        def datagouv_full_extract() -> dict:
            from scrapers.dataGouv import DataGouvService
            filtres = [
                {"etat_administratif": "A", "activite_principale": code}
                for code in DATAGOUV_NAF
            ]
            raw = DataGouvService().source_scraping(filtre=filtres)
            logger.info(f"[DATAGOUV FULL] {len(raw)} entreprises extraites")
            return {"records": raw, "count": len(raw), "watermark": datetime.now().isoformat()}

        @task(task_id="datagouv_transform")
        def datagouv_transform(extract_result: dict) -> dict:
            from transforms.datagouv_transform import transform_datagouv
            transformed = transform_datagouv(extract_result["records"])
            return {"records": transformed, "count": len(transformed)}

        @task(task_id="datagouv_load_raw")
        def datagouv_load_raw(transform_result: dict, **context) -> dict:
            from db.crud import bulk_insert_raw
            run_id   = context["run_id"]
            inserted = bulk_insert_raw(transform_result["records"], run_id)
            return {"run_id": run_id, "inserted": inserted}

        @task(task_id="datagouv_clean_dedup")
        def datagouv_clean_dedup(load_result: dict) -> dict:
            from db.crud import upsert_clean_from_raw_datagouv, merge_siren_duplicates
            run_id   = load_result["run_id"]
            upserted = upsert_clean_from_raw_datagouv(run_id)
            merge_siren_duplicates()
            return {"run_id": run_id, "upserted": upserted}

        @task(task_id="datagouv_load_clean")
        def datagouv_load_clean(dedup_result: dict, extract_result: dict) -> dict:
            from db.crud import update_sync_state
            update_sync_state(
                source    = "DATAGOUV",
                run_id    = dedup_result["run_id"],
                last_sync = datetime.now(),
                nb_raw    = extract_result["count"],
                nb_clean  = dedup_result["upserted"],
            )
            return {
                "source":    "DATAGOUV",
                "raw":       extract_result["count"],
                "clean":     dedup_result["upserted"],
                "watermark": extract_result["watermark"],
            }

        ext  = datagouv_full_extract()
        tr   = datagouv_transform(ext)
        lr   = datagouv_load_raw(tr)
        dd   = datagouv_clean_dedup(lr)
        lc   = datagouv_load_clean(dd, ext)
        return lc

    # ─────────────────────────────────────────────
    # MERGE REPORT + CLEANUP
    # ─────────────────────────────────────────────

    @task(task_id="merge_report")
    def merge_report(boamp_result: dict, datagouv_result: dict) -> dict:
        total_raw   = boamp_result["raw"] + datagouv_result["raw"]
        total_clean = boamp_result["clean"] + datagouv_result["clean"]
        logger.info("=" * 60)
        logger.info("[FULL REFRESH RAPPORT]")
        logger.info(f"  BOAMP    — raw: {boamp_result['raw']} | clean: {boamp_result['clean']}")
        logger.info(f"  DATAGOUV — raw: {datagouv_result['raw']} | clean: {datagouv_result['clean']}")
        logger.info(f"  TOTAL    — raw: {total_raw} | clean: {total_clean}")
        logger.info("=" * 60)
        return {"total_raw": total_raw, "total_clean": total_clean}

    @task(task_id="cleanup")
    def cleanup(report: dict) -> None:
        logger.info(f"[CLEANUP] Full refresh terminé — {report['total_clean']} leads en base")

    # ─────────────────────────────────────────────
    # ORCHESTRATION
    # ─────────────────────────────────────────────
    b_result = boamp_pipeline()
    d_result = datagouv_pipeline()
    report   = merge_report(b_result, d_result)
    cleanup(report)


etl_full_refresh()

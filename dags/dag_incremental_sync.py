"""
DAG 2 : etl_incremental_sync
But : synchronisation automatique incrémentale (delta)
Déclenchement : toutes les 6 heures
Airflow 2.8.1 — TaskFlow API
"""
import os
import logging
from datetime import datetime

from airflow.decorators import dag, task, task_group

import sys
sys.path.insert(0, "/opt/airflow/ETL_pipeline")

logger = logging.getLogger(__name__)

BOAMP_CODES  = ["186", "14", "453", "463", "454", "163"]


@dag(
    dag_id="etl_incremental_sync",
    start_date=datetime(2026, 1, 1),
    schedule="0 */6 * * *",           # toutes les 6 heures
    catchup=False,
    max_active_runs=1,
    tags=["etl", "incremental", "boamp", "datagouv", "sirene"],
    doc_md="""
    ## ETL Incremental Sync
    Synchronisation delta toutes les 6h.
    - BOAMP : nouveaux avis depuis la dernière sync
    - DataGouv/Sirene : entreprises modifiées depuis la dernière sync
    """,
)
def etl_incremental_sync():

    # ─────────────────────────────────────────────
    # CONTEXTE INITIAL
    # ─────────────────────────────────────────────

    @task(task_id="get_last_sync_context")
    def get_last_sync_context() -> dict:
        from db.crud import get_last_sync
        boamp_sync    = get_last_sync("BOAMP")
        datagouv_sync = get_last_sync("DATAGOUV")
        logger.info(f"[SYNC CONTEXT] BOAMP: {boamp_sync} | DATAGOUV: {datagouv_sync}")
        return {
            "boamp_last_sync":    boamp_sync.isoformat(),
            "datagouv_last_sync": datagouv_sync.isoformat(),
        }

    # ─────────────────────────────────────────────
    # BOAMP DELTA BRANCH
    # ─────────────────────────────────────────────

    @task_group(group_id="boamp_delta")
    def boamp_delta(sync_context: dict):

        @task(task_id="boamp_delta_extract")
        def boamp_delta_extract(sync_context: dict) -> dict:
            from scrapers.boamp import BoampService
            last_sync  = sync_context["boamp_last_sync"]
            aujourdhui = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
            codes_fmt  = ",".join([f'"{c}"' for c in BOAMP_CODES])
            filtre     = (
                f'descripteur_code IN ({codes_fmt})'
                f' AND datelimitereponse >= "{aujourdhui}"'
                f' AND dateparution >= "{last_sync}"'
            )
            logger.info(f"[BOAMP DELTA] Extraction depuis {last_sync}")
            raw = BoampService().source_scraping(filtre=filtre)
            logger.info(f"[BOAMP DELTA] {len(raw)} nouveaux avis")
            return {"records": raw, "count": len(raw), "watermark": aujourdhui}

        @task(task_id="boamp_transform")
        def boamp_transform(extract_result: dict) -> dict:
            from transforms.boamp_transform import transform_boamp
            if not extract_result["records"]:
                logger.info("[BOAMP TRANSFORM] Aucune donnée à transformer")
                return {"records": [], "count": 0}
            transformed = transform_boamp(extract_result["records"])
            return {"records": transformed, "count": len(transformed)}

        @task(task_id="boamp_load_raw")
        def boamp_load_raw(transform_result: dict, **context) -> dict:
            from db.crud import bulk_insert_raw
            if not transform_result["records"]:
                return {"run_id": context["run_id"], "inserted": 0}
            run_id   = context["run_id"]
            inserted = bulk_insert_raw(transform_result["records"], run_id)
            return {"run_id": run_id, "inserted": inserted}

        @task(task_id="boamp_clean_dedup")
        def boamp_clean_dedup(load_result: dict) -> dict:
            from db.crud import upsert_clean_from_raw_boamp, merge_siren_duplicates
            run_id   = load_result["run_id"]
            upserted = upsert_clean_from_raw_boamp(run_id)
            merge_siren_duplicates()
            return {"run_id": run_id, "upserted": upserted}

        @task(task_id="boamp_upsert_clean")
        def boamp_upsert_clean(dedup_result: dict, extract_result: dict) -> dict:
            from db.crud import update_sync_state
            update_sync_state(
                source    = "BOAMP",
                run_id    = dedup_result["run_id"],
                last_sync = datetime.now(),
                nb_raw    = extract_result["count"],
                nb_clean  = dedup_result["upserted"],
            )
            return {
                "source":  "BOAMP",
                "raw":     extract_result["count"],
                "clean":   dedup_result["upserted"],
            }

        ext = boamp_delta_extract(sync_context)
        tr  = boamp_transform(ext)
        lr  = boamp_load_raw(tr)
        dd  = boamp_clean_dedup(lr)
        lc  = boamp_upsert_clean(dd, ext)
        return lc

    # ─────────────────────────────────────────────
    # DATAGOUV/SIRENE DELTA BRANCH
    # ─────────────────────────────────────────────

    @task_group(group_id="datagouv_delta")
    def datagouv_delta(sync_context: dict):

        @task(task_id="sirene_detect_changes")
        def sirene_detect_changes(sync_context: dict) -> dict:
            """Récupère les SIREN modifiés depuis Sirene INSEE."""
            from scrapers.sirene import SireneService
            last_sync = sync_context["datagouv_last_sync"]
            token     = os.environ.get("INSEE_TOKEN", "")
            if not token:
                logger.warning("[SIRENE] INSEE_TOKEN manquant — skip Sirene")
                return {"records": [], "count": 0, "skipped": True}
            logger.info(f"[SIRENE] Détection des changements depuis {last_sync}")
            raw = SireneService(token=token).source_scraping(last_sync)
            logger.info(f"[SIRENE] {len(raw)} entrées modifiées")
            return {"records": raw, "count": len(raw), "skipped": False}

        @task(task_id="datagouv_transform")
        def datagouv_transform(detect_result: dict) -> dict:
            from transforms.datagouv_transform import transform_datagouv
            if not detect_result["records"]:
                return {"records": [], "count": 0}
            transformed = transform_datagouv(detect_result["records"])
            return {"records": transformed, "count": len(transformed)}

        @task(task_id="datagouv_load_raw")
        def datagouv_load_raw(transform_result: dict, **context) -> dict:
            from db.crud import bulk_insert_raw
            if not transform_result["records"]:
                return {"run_id": context["run_id"], "inserted": 0}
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

        @task(task_id="datagouv_upsert_clean")
        def datagouv_upsert_clean(dedup_result: dict, detect_result: dict) -> dict:
            from db.crud import update_sync_state
            update_sync_state(
                source    = "DATAGOUV",
                run_id    = dedup_result["run_id"],
                last_sync = datetime.now(),
                nb_raw    = detect_result["count"],
                nb_clean  = dedup_result["upserted"],
            )
            return {
                "source": "DATAGOUV",
                "raw":    detect_result["count"],
                "clean":  dedup_result["upserted"],
            }

        det = sirene_detect_changes(sync_context)
        tr  = datagouv_transform(det)
        lr  = datagouv_load_raw(tr)
        dd  = datagouv_clean_dedup(lr)
        lc  = datagouv_upsert_clean(dd, det)
        return lc

    # ─────────────────────────────────────────────
    # RAPPORT + CLEANUP
    # ─────────────────────────────────────────────

    @task(task_id="global_report")
    def global_report(boamp_result: dict, datagouv_result: dict) -> dict:
        total_raw   = boamp_result["raw"] + datagouv_result["raw"]
        total_clean = boamp_result["clean"] + datagouv_result["clean"]
        logger.info("=" * 60)
        logger.info("[INCREMENTAL SYNC RAPPORT]")
        logger.info(f"  BOAMP    — raw: {boamp_result['raw']} | clean: {boamp_result['clean']}")
        logger.info(f"  DATAGOUV — raw: {datagouv_result['raw']} | clean: {datagouv_result['clean']}")
        logger.info(f"  TOTAL    — raw: {total_raw} | clean: {total_clean}")
        logger.info("=" * 60)
        return {"total_raw": total_raw, "total_clean": total_clean}

    @task(task_id="cleanup")
    def cleanup(report: dict) -> None:
        logger.info(f"[CLEANUP] Sync incrémentale terminée — {report['total_clean']} leads mis à jour")

    # ─────────────────────────────────────────────
    # ORCHESTRATION
    # ─────────────────────────────────────────────
    ctx      = get_last_sync_context()
    b_result = boamp_delta(ctx)
    d_result = datagouv_delta(ctx)
    report   = global_report(b_result, d_result)
    cleanup(report)


etl_incremental_sync()

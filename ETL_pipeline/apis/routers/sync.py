"""
Router FastAPI — Sync & DAG triggers
Suppression des exports Excel : toutes les données sont en base PostgreSQL.
"""
import httpx
import logging
from datetime import datetime
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional

router = APIRouter(prefix="/sync", tags=["sync"])
logger = logging.getLogger(__name__)

AIRFLOW_BASE_URL = "http://airflow-webserver:8080/api/v1"
AIRFLOW_USER = "admin"
AIRFLOW_PASSWORD = "admin"


class SearchRequest(BaseModel):
    query: Optional[str] = None
    siren: Optional[str] = None
    activite_principale: Optional[str] = None


class TriggerResponse(BaseModel):
    dag_run_id: str
    dag_id: str
    state: str
    message: str


async def _trigger_dag(dag_id: str, conf: dict = None) -> dict:
    run_id = f"api_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    payload = {"dag_run_id": run_id, "conf": conf or {}}

    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"{AIRFLOW_BASE_URL}/dags/{dag_id}/dagRuns",
            json=payload,
            auth=(AIRFLOW_USER, AIRFLOW_PASSWORD),
            timeout=10.0,
        )

    if resp.status_code not in (200, 201):
        raise HTTPException(
            status_code=502,
            detail=f"Airflow error {resp.status_code}: {resp.text}"
        )

    return resp.json()


@router.post("/full-refresh", response_model=TriggerResponse)
async def trigger_full_refresh():
    result = await _trigger_dag("etl_full_refresh")
    return TriggerResponse(
        dag_run_id=result["dag_run_id"],
        dag_id="etl_full_refresh",
        state=result.get("state", "queued"),
        message="Full refresh déclenché",
    )


@router.post("/incremental", response_model=TriggerResponse)
async def trigger_incremental():
    result = await _trigger_dag("etl_incremental_sync")
    return TriggerResponse(
        dag_run_id=result["dag_run_id"],
        dag_id="etl_incremental_sync",
        state=result.get("state", "queued"),
        message="Sync incrémentale déclenchée",
    )


@router.post("/search", response_model=TriggerResponse)
async def search_lead(request: SearchRequest):
    if not any([request.query, request.siren, request.activite_principale]):
        raise HTTPException(
            status_code=400,
            detail="Fournir au moins un paramètre : query, siren ou activite_principale"
        )

    conf = {
        "query": request.query,
        "siren": request.siren,
        "activite_principale": request.activite_principale,
    }

    result = await _trigger_dag("etl_search_lead", conf=conf)
    return TriggerResponse(
        dag_run_id=result["dag_run_id"],
        dag_id="etl_search_lead",
        state=result.get("state", "queued"),
        message="Recherche lancée — résultats disponibles en base après exécution",
    )
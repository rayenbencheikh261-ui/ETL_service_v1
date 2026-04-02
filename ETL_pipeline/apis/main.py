"""
FastAPI — ETL Pipeline v2
API de consultation des leads et déclenchement des DAGs.
"""
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from apis.routers.entreprise import router as entreprise_router
from apis.routers.sync       import router as sync_router

app = FastAPI(
    title       = "ETL Lead API",
    description = "API de gestion des leads BOAMP / DataGouv",
    version     = "2.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins  = ["*"],
    allow_methods  = ["*"],
    allow_headers  = ["*"],
)

app.include_router(entreprise_router)
app.include_router(sync_router)


@app.get("/health")
def health():
    return {"status": "ok", "version": "2.0.0"}

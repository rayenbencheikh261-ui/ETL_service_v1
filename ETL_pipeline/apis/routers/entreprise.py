"""
Router FastAPI — Entreprises / Leads
Lecture depuis PostgreSQL uniquement (suppression des exports Excel).
"""
import logging
from typing import Optional
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

router = APIRouter(prefix="/entreprises", tags=["entreprises"])
logger = logging.getLogger(__name__)


# =============================================================================
# SCHEMAS
# =============================================================================

class LeadOut(BaseModel):
    siren:               Optional[str]
    siret:               Optional[str]
    nom:                 Optional[str]
    secteur_activite:    Optional[str]
    forme_juridique:     Optional[str]
    ville:               Optional[str]
    code_postal:         Optional[str]
    adresse_email:       Optional[str]
    num_tel:             Optional[str]
    taille_entrep:       Optional[str]
    categorie_entreprise:Optional[str]
    ca:                  Optional[int]
    nb_locaux:           Optional[int]
    appels_offres:       Optional[list]
    sources:             Optional[dict]
    date_modification_source: Optional[str]

    class Config:
        from_attributes = True


class PaginatedLeads(BaseModel):
    total:  int
    page:   int
    limit:  int
    items:  list[LeadOut]


# =============================================================================
# ENDPOINTS
# =============================================================================

@router.get("/", response_model=PaginatedLeads)
def list_leads(
    page:             int = Query(1, ge=1),
    limit:            int = Query(50, ge=1, le=500),
    secteur:          Optional[str] = None,
    ville:            Optional[str] = None,
    has_email:        Optional[bool] = None,
    has_appels_offres:Optional[bool] = None,
):
    """
    Liste paginée des leads propres depuis clean_leads.
    Filtres disponibles : secteur, ville, has_email, has_appels_offres.
    """
    from db.database import execute_sql

    conditions = ["1=1"]
    params: dict = {}

    if secteur:
        conditions.append("secteur_activite ILIKE :secteur")
        params["secteur"] = f"%{secteur}%"
    if ville:
        conditions.append("ville ILIKE :ville")
        params["ville"] = f"%{ville}%"
    if has_email is True:
        conditions.append("adresse_email IS NOT NULL AND adresse_email != ''")
    if has_email is False:
        conditions.append("adresse_email IS NULL OR adresse_email = ''")
    if has_appels_offres is True:
        conditions.append("jsonb_array_length(appels_offres) > 0")
    if has_appels_offres is False:
        conditions.append("jsonb_array_length(appels_offres) = 0")

    where_clause = " AND ".join(conditions)

    # Count
    count_sql = f"SELECT COUNT(*) AS total FROM clean_leads WHERE {where_clause}"
    total = execute_sql(count_sql, params)[0]["total"]

    # Data
    offset = (page - 1) * limit
    params.update({"limit": limit, "offset": offset})
    data_sql = f"""
        SELECT siren, siret, nom, secteur_activite, forme_juridique,
               ville, code_postal, adresse_email, num_tel,
               taille_entrep, categorie_entreprise, ca, nb_locaux,
               appels_offres, sources,
               date_modification_source::text AS date_modification_source
        FROM clean_leads
        WHERE {where_clause}
        ORDER BY date_modification_source DESC NULLS LAST
        LIMIT :limit OFFSET :offset
    """
    rows = execute_sql(data_sql, params)

    return PaginatedLeads(total=total, page=page, limit=limit, items=rows)


@router.get("/{siren}", response_model=LeadOut)
def get_lead_by_siren(siren: str):
    """Récupère un lead par son SIREN."""
    from db.database import execute_sql

    sql = """
        SELECT siren, siret, nom, secteur_activite, forme_juridique,
               ville, code_postal, adresse_email, num_tel,
               taille_entrep, categorie_entreprise, ca, nb_locaux,
               appels_offres, sources,
               date_modification_source::text AS date_modification_source
        FROM clean_leads
        WHERE siren = :siren
        LIMIT 1
    """
    rows = execute_sql(sql, {"siren": siren})
    if not rows:
        raise HTTPException(status_code=404, detail=f"Lead SIREN {siren} introuvable")
    return rows[0]


@router.get("/stats/summary")
def get_stats():
    """Statistiques globales sur les leads en base."""
    from db.database import execute_sql

    sql = """
        SELECT
            COUNT(*)                                        AS total_leads,
            COUNT(*) FILTER (WHERE adresse_email IS NOT NULL) AS avec_email,
            COUNT(*) FILTER (WHERE siren IS NOT NULL)       AS avec_siren,
            COUNT(*) FILTER (WHERE jsonb_array_length(appels_offres) > 0) AS avec_appels_offres,
            COUNT(DISTINCT secteur_activite)                AS nb_secteurs,
            MAX(date_modification_source)::text             AS derniere_maj
        FROM clean_leads
    """
    stats = execute_sql(sql)[0]

    sync_sql = """
        SELECT source, last_sync::text, nb_raw_inseres, nb_clean_upserted, statut
        FROM sync_state
        ORDER BY source
    """
    sync_states = execute_sql(sync_sql)

    return {
        "leads":      stats,
        "sync_state": sync_states,
    }


@router.get("/search/query")
def search_leads(
    q:     str = Query(..., min_length=2, description="Nom ou SIREN"),
    limit: int = Query(20, ge=1, le=100),
):
    """Recherche full-text sur nom ou SIREN dans clean_leads."""
    from db.database import execute_sql

    sql = """
        SELECT siren, siret, nom, secteur_activite, ville,
               adresse_email, num_tel,
               date_modification_source::text AS date_modification_source
        FROM clean_leads
        WHERE nom ILIKE :q OR siren ILIKE :q OR siret ILIKE :q
        ORDER BY date_modification_source DESC NULLS LAST
        LIMIT :limit
    """
    rows = execute_sql(sql, {"q": f"%{q}%", "limit": limit})
    return {"query": q, "count": len(rows), "items": rows}

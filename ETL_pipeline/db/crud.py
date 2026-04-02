"""
CRUD — sync_state, raw_leads, clean_leads
Version alignée avec le schéma v2 :
- sync_state.last_successful_sync / status / records_processed
- clean_leads.canonical_key
- fusion métier par SIREN puis SIRET
- comptage réel via RETURNING
"""
import logging
from datetime import datetime
from typing import Optional

from sqlalchemy.dialects.postgresql import insert as pg_insert

from db.models import SyncState, RawLead
from db.database import get_session, execute_sql

logger = logging.getLogger(__name__)


# =============================================================================
# SYNC STATE
# =============================================================================

def get_last_sync(source: str) -> datetime:
    """
    Retourne la date de dernière sync.
    Défaut : 2020-01-01 si aucune ligne n'existe.
    """
    with get_session() as db:
        state = db.query(SyncState).filter(SyncState.source == source).first()
        if state and state.last_successful_sync:
            logger.info(f"[SYNC] Dernière sync {source} : {state.last_successful_sync}")
            return state.last_successful_sync

    logger.warning(f"[SYNC] Aucune sync pour {source} — défaut 2020-01-01")
    return datetime(2020, 1, 1)


def update_sync_state(
    source: str,
    run_id: str,
    last_sync: datetime,
    nb_raw: int = 0,
    nb_clean: int = 0,
    statut: str = "OK",
    message_erreur: Optional[str] = None,
) -> None:
    """
    Upsert de l'état de synchronisation, aligné sur le nouveau schéma.
    """
    status_value = statut if not message_erreur else f"{statut}: {message_erreur[:200]}"

    with get_session() as db:
        state = db.query(SyncState).filter(SyncState.source == source).first()

        if state:
            state.last_successful_sync = last_sync
            state.last_run_id = run_id
            state.status = status_value
            state.records_processed = int(nb_raw or 0)
        else:
            db.add(
                SyncState(
                    source=source,
                    last_successful_sync=last_sync,
                    last_run_id=run_id,
                    status=status_value,
                    records_processed=int(nb_raw or 0),
                )
            )

    logger.info(
        f"[SYNC] {source} mis à jour — last_successful_sync={last_sync} | raw:{nb_raw} clean:{nb_clean}"
    )


# =============================================================================
# RAW LEADS
# =============================================================================

def bulk_insert_raw(records: list[dict], run_id: str) -> int:
    """
    Insertion en masse dans raw_leads.
    Idempotent : ignore les doublons (source, source_id).
    Retourne le nombre de lignes insérées.
    """
    if not records:
        return 0

    normalized = []
    for r in records:
        item = dict(r)
        item["run_id"] = run_id
        normalized.append(item)

    stmt = pg_insert(RawLead).values(normalized)
    stmt = stmt.on_conflict_do_nothing(index_elements=["source", "source_id"])

    with get_session() as db:
        result = db.execute(stmt)
        inserted = int(result.rowcount or 0)

    logger.info(f"[RAW] {inserted}/{len(normalized)} lignes insérées (run={run_id})")
    return inserted


def get_existing_source_ids(source: str, source_ids: list[str]) -> set[str]:
    """Retourne les source_id déjà présents en base pour cette source."""
    if not source_ids:
        return set()

    sql = """
        SELECT source_id
        FROM raw_leads
        WHERE source = :source
          AND source_id = ANY(:ids)
    """
    rows = execute_sql(sql, {"source": source, "ids": source_ids})
    return {r["source_id"] for r in rows}


# =============================================================================
# CLEAN LEADS — HELPERS
# =============================================================================

_CANONICAL_KEY_SQL = """
CASE
    WHEN NULLIF(TRIM(COALESCE(r.siren, '')), '') IS NOT NULL THEN 'SIREN:' || TRIM(r.siren)
    WHEN NULLIF(TRIM(COALESCE(r.siret, '')), '') IS NOT NULL THEN 'SIRET:' || TRIM(r.siret)
    ELSE r.source || ':' || r.source_id
END
"""


def _upsert_clean_from_raw(source: str, run_id: str) -> int:
    """
    Upsert générique depuis raw_leads vers clean_leads.

    Règles :
    - canonical_key = SIREN si présent, sinon SIRET, sinon source:source_id
    - si plusieurs lignes RAW ont la même canonical_key dans le même run,
      on garde la plus récente
    - sur conflit, on complète les champs manquants
    - si la ligne entrante est plus fraîche, elle remplace les champs structurés
    """
    sql = f"""
    WITH ranked_raw AS (
        SELECT
            r.*,
            {_CANONICAL_KEY_SQL} AS canonical_key,
            ROW_NUMBER() OVER (
                PARTITION BY {_CANONICAL_KEY_SQL}
                ORDER BY
                    r.date_modification_source DESC NULLS LAST,
                    r.updated_at DESC NULLS LAST,
                    r.created_at DESC NULLS LAST,
                    r.source_id DESC
            ) AS rn
        FROM raw_leads r
        WHERE r.source = :source
          AND r.run_id = :run_id
          AND (
                r.nom IS NOT NULL
             OR r.siren IS NOT NULL
             OR r.siret IS NOT NULL
          )
    )
    INSERT INTO clean_leads (
        canonical_key,
        source,
        source_id,
        siren,
        siret,
        nom,
        secteur_activite,
        forme_juridique,
        ville,
        code_postal,
        pays,
        num_tel,
        taille_entrep,
        categorie_entreprise,
        nb_locaux,
        ca,
        date_creation_entreprise,
        donnees_brutes,
        sources_champs,
        date_modification_source,
        date_modification,
        last_run_id,
        created_at,
        updated_at
    )
    SELECT
        r.canonical_key,
        r.source,
        r.source_id,
        NULLIF(TRIM(COALESCE(r.siren, '')), ''),
        NULLIF(TRIM(COALESCE(r.siret, '')), ''),
        NULLIF(TRIM(COALESCE(r.nom, '')), ''),
        NULLIF(TRIM(COALESCE(r.secteur_activite, '')), ''),
        NULLIF(TRIM(COALESCE(r.forme_juridique, '')), ''),
        NULLIF(TRIM(COALESCE(r.ville, '')), ''),
        NULLIF(TRIM(COALESCE(r.code_postal, '')), ''),
        COALESCE(NULLIF(TRIM(COALESCE(r.pays, '')), ''), 'France'),
        NULLIF(TRIM(COALESCE(r.num_tel, '')), ''),
        NULLIF(TRIM(COALESCE(r.taille_entrep, '')), ''),
        NULLIF(TRIM(COALESCE(r.categorie_entreprise, '')), ''),
        r.nb_locaux,
        r.ca,
        r.date_creation_entreprise,
        COALESCE(r.donnees_brutes, '{{}}'::jsonb),
        COALESCE(r.sources_champs, '{{}}'::jsonb),
        r.date_modification_source,
        NOW(),
        :run_id,
        NOW(),
        NOW()
    FROM ranked_raw r
    WHERE r.rn = 1
    ON CONFLICT (canonical_key) DO UPDATE SET
        source = COALESCE(clean_leads.source, EXCLUDED.source),
        source_id = COALESCE(clean_leads.source_id, EXCLUDED.source_id),
        siren = COALESCE(clean_leads.siren, EXCLUDED.siren),
        siret = COALESCE(clean_leads.siret, EXCLUDED.siret),

        nom = CASE
            WHEN clean_leads.nom IS NULL THEN EXCLUDED.nom
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.nom, clean_leads.nom)
            ELSE clean_leads.nom
        END,

        secteur_activite = CASE
            WHEN clean_leads.secteur_activite IS NULL THEN EXCLUDED.secteur_activite
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.secteur_activite, clean_leads.secteur_activite)
            ELSE clean_leads.secteur_activite
        END,

        forme_juridique = CASE
            WHEN clean_leads.forme_juridique IS NULL THEN EXCLUDED.forme_juridique
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.forme_juridique, clean_leads.forme_juridique)
            ELSE clean_leads.forme_juridique
        END,

        ville = CASE
            WHEN clean_leads.ville IS NULL THEN EXCLUDED.ville
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.ville, clean_leads.ville)
            ELSE clean_leads.ville
        END,

        code_postal = CASE
            WHEN clean_leads.code_postal IS NULL THEN EXCLUDED.code_postal
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.code_postal, clean_leads.code_postal)
            ELSE clean_leads.code_postal
        END,

        pays = CASE
            WHEN clean_leads.pays IS NULL THEN EXCLUDED.pays
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.pays, clean_leads.pays)
            ELSE clean_leads.pays
        END,

        num_tel = CASE
            WHEN clean_leads.num_tel IS NULL THEN EXCLUDED.num_tel
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.num_tel, clean_leads.num_tel)
            ELSE clean_leads.num_tel
        END,

        taille_entrep = CASE
            WHEN clean_leads.taille_entrep IS NULL THEN EXCLUDED.taille_entrep
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.taille_entrep, clean_leads.taille_entrep)
            ELSE clean_leads.taille_entrep
        END,

        categorie_entreprise = CASE
            WHEN clean_leads.categorie_entreprise IS NULL THEN EXCLUDED.categorie_entreprise
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.categorie_entreprise, clean_leads.categorie_entreprise)
            ELSE clean_leads.categorie_entreprise
        END,

        nb_locaux = CASE
            WHEN clean_leads.nb_locaux IS NULL THEN EXCLUDED.nb_locaux
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.nb_locaux, clean_leads.nb_locaux)
            ELSE clean_leads.nb_locaux
        END,

        ca = CASE
            WHEN clean_leads.ca IS NULL THEN EXCLUDED.ca
            WHEN EXCLUDED.date_modification_source IS NOT NULL
                 AND (
                     clean_leads.date_modification_source IS NULL
                     OR EXCLUDED.date_modification_source > clean_leads.date_modification_source
                 )
            THEN COALESCE(EXCLUDED.ca, clean_leads.ca)
            ELSE clean_leads.ca
        END,

        date_creation_entreprise = CASE
            WHEN clean_leads.date_creation_entreprise IS NULL THEN EXCLUDED.date_creation_entreprise
            ELSE clean_leads.date_creation_entreprise
        END,

        donnees_brutes = COALESCE(clean_leads.donnees_brutes, '{{}}'::jsonb)
                         || COALESCE(EXCLUDED.donnees_brutes, '{{}}'::jsonb),

        sources_champs = COALESCE(clean_leads.sources_champs, '{{}}'::jsonb)
                         || COALESCE(EXCLUDED.sources_champs, '{{}}'::jsonb),

        date_modification_source = CASE
            WHEN clean_leads.date_modification_source IS NULL THEN EXCLUDED.date_modification_source
            WHEN EXCLUDED.date_modification_source IS NULL THEN clean_leads.date_modification_source
            ELSE GREATEST(clean_leads.date_modification_source, EXCLUDED.date_modification_source)
        END,

        date_modification = NOW(),
        last_run_id = :run_id,
        updated_at = NOW()
    RETURNING canonical_key
    """
    rows = execute_sql(sql, {"source": source, "run_id": run_id})
    logger.info(f"[CLEAN] Upsert {source} run={run_id} | affected={len(rows)}")
    return len(rows)


# =============================================================================
# CLEAN LEADS — UPSERT DEPUIS RAW
# =============================================================================

def upsert_clean_from_raw_boamp(run_id: str) -> int:
    return _upsert_clean_from_raw("BOAMP", run_id)


def upsert_clean_from_raw_datagouv(run_id: str) -> int:
    return _upsert_clean_from_raw("DATAGOUV", run_id)


def merge_siren_duplicates() -> int:
    """
    Déduplication défensive.
    En théorie, canonical_key basé sur SIREN puis SIRET évite déjà ces doublons.
    Cette fonction supprime les doublons SIREN résiduels s'il en reste.
    """
    merge_sql = """
    WITH ranked AS (
        SELECT
            id,
            siren,
            ROW_NUMBER() OVER (
                PARTITION BY siren
                ORDER BY
                    date_modification_source DESC NULLS LAST,
                    updated_at DESC NULLS LAST,
                    created_at DESC NULLS LAST,
                    id
            ) AS rn
        FROM clean_leads
        WHERE siren IS NOT NULL
    ),
    to_delete AS (
        SELECT id
        FROM ranked
        WHERE rn > 1
    )
    DELETE FROM clean_leads c
    USING to_delete d
    WHERE c.id = d.id
    RETURNING c.id
    """
    rows = execute_sql(merge_sql)
    logger.info(f"[MERGE] Déduplication SIREN terminée | deleted={len(rows)}")
    return len(rows)
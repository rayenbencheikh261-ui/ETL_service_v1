# ETL Service v2 — BOAMP / DataGouv

Pipeline ETL complet pour l'extraction, transformation et chargement de leads depuis **BOAMP** et **data.gouv.fr**, avec synchronisation incrémentale et stockage exclusivement en **PostgreSQL**.

---

## Architecture globale

```
┌─────────────────────────────────────────────────────────────────┐
│                        SOURCES EXTERNES                          │
│   BOAMP API          DataGouv API       Sirene INSEE API         │
└────────┬────────────────────┬────────────────────┬──────────────┘
         │                    │                    │
         ▼                    ▼                    ▼
┌─────────────────────────────────────────────────────────────────┐
│                    AIRFLOW 2.8.1 (TaskFlow)                      │
│                                                                  │
│  DAG 1: etl_full_refresh     (manuel)                           │
│  DAG 2: etl_incremental_sync (toutes les 6h)                    │
│  DAG 3: etl_search_lead      (à la demande / API)               │
└────────────────────────────┬────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│                    PostgreSQL                                     │
│                                                                  │
│  raw_leads    ← données brutes par run                          │
│  clean_leads  ← 1 ligne par SIREN, fusionné + normalisé         │
│  sync_state   ← watermarks par source                           │
└────────────────────────────┬────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│                    FastAPI :8000                                  │
│                                                                  │
│  GET  /entreprises/          → liste paginée                    │
│  GET  /entreprises/{siren}   → détail par SIREN                 │
│  GET  /entreprises/stats/summary → KPIs                         │
│  POST /sync/search           → déclenche etl_search_lead        │
│  POST /sync/full-refresh     → déclenche etl_full_refresh       │
│  POST /sync/incremental      → déclenche etl_incremental_sync   │
└─────────────────────────────────────────────────────────────────┘
```

---

## Pipeline ETL — étapes dans l'ordre

```
1. Extract    → scraping API (BOAMP / DataGouv / Sirene)
2. Transform  → normalisation + enrichissement JSONB
3. Load RAW   → INSERT dans raw_leads (idempotent, run_id)
4. Upsert     → INSERT … ON CONFLICT DO UPDATE vers clean_leads
5. Merge      → fusion des doublons SIREN/SIRET
6. Sync State → mise à jour du watermark
```

---

## Logique incrémentale

- **Watermark** : `sync_state.last_sync` par source (BOAMP, DATAGOUV)
- **BOAMP** : filtre `dateparution >= last_sync` dans la requête API
- **Sirene** : filtre `dateDernierTraitementUniteLegale:[last_sync TO *]`
- **Fraîcheur** : upsert ne met à jour un champ que si `date_modification_source > existante`

---

## Modèle de données

### raw_leads
Staging — une ligne par enregistrement brut extrait.
- `source` : `'BOAMP'` ou `'DATAGOUV'`
- `source_id` : id_avis BOAMP ou siren DataGouv
- `donnees_brutes` : JSONB complet de l'API source
- `run_id` : identifiant du run Airflow

### clean_leads
Table finale — **1 ligne par SIREN**.
- Données fusionnées : les champs vides sont complétés par l'autre source
- `appels_offres` : JSONB array de tous les AO liés à l'entreprise
- `sources` : tracabilité champ par champ (ex: `{"nom": "BOAMP", "siren": "DATAGOUV"}`)
- `date_modification_source` : watermark pour la fraîcheur

### sync_state
- `last_sync` : dernière date de synchronisation par source
- `nb_raw_inseres`, `nb_clean_upserted` : métriques par run

---

## Structure des fichiers

```
ETL_service_v2/
├── dags/
│   ├── dag_full_refresh.py       ← DAG 1 : chargement complet
│   ├── dag_incremental_sync.py   ← DAG 2 : sync toutes les 6h
│   └── dag_search_lead.py        ← DAG 3 : recherche à la demande
│
├── ETL_pipeline/
│   ├── scrapers/
│   │   ├── base_scraper.py       ← HTTP + retry + rate-limit
│   │   ├── boamp.py              ← scraper BOAMP API
│   │   ├── dataGouv.py           ← scraper recherche-entreprises
│   │   └── sirene.py             ← scraper Sirene INSEE
│   │
│   ├── transforms/
│   │   ├── boamp_transform.py    ← normalisation + enrichissement JSONB
│   │   └── datagouv_transform.py ← normalisation DataGouv
│   │
│   ├── db/
│   │   ├── database.py           ← connexion SQLAlchemy + session
│   │   ├── models.py             ← RawLead, CleanLead, SyncState
│   │   └── crud.py               ← bulk_insert, upsert, merge, sync
│   │
│   └── apis/
│       ├── main.py               ← FastAPI app
│       └── routers/
│           ├── entreprise.py     ← GET /entreprises (liste, détail, stats)
│           └── sync.py           ← POST /sync (trigger DAGs)
│
├── sql/
│   ├── 01_schema.sql             ← CREATE TABLE + INDEX + TRIGGER
│   └── 02_queries.sql            ← requêtes métier commentées
│
├── docker-compose.yml
├── dockerfile.airflow
├── dockerfile.apis
├── requirements.txt
└── requirements.airflow.txt
```

---

## Démarrage rapide

```bash
# 1. Variables d'environnement
echo "INSEE_TOKEN=votre_token_insee" > .env

# 2. Build + démarrage
docker compose up --build -d

# 3. Attendre que Airflow soit prêt (~60s)
docker compose logs -f airflow-webserver

# 4. UI Airflow : http://localhost:8080
#    Login : admin / admin

# 5. API FastAPI : http://localhost:8000/docs
```

### Lancer le full refresh (première fois)
```bash
# Via l'UI Airflow : activer et déclencher manuellement "etl_full_refresh"
# Ou via API :
curl -X POST http://localhost:8000/sync/full-refresh
```

### Rechercher un lead
```bash
curl -X POST http://localhost:8000/sync/search \
  -H "Content-Type: application/json" \
  -d '{"query": "SSII Paris", "activite_principale": "62.01Z"}'
```

### Consulter les leads
```bash
# Liste avec filtres
curl "http://localhost:8000/entreprises/?secteur=62.01Z&has_email=true&limit=50"

# Par SIREN
curl "http://localhost:8000/entreprises/123456789"

# Stats globales
curl "http://localhost:8000/entreprises/stats/summary"
```

---

## Indexation PostgreSQL

| Table        | Index                          | Usage                          |
|-------------|-------------------------------|-------------------------------|
| raw_leads   | `(siren)`                     | jointure lors de l'upsert      |
| raw_leads   | `(siret)`                     | fusion SIRET                  |
| raw_leads   | `(source, source_id)`         | idempotence                   |
| raw_leads   | `(date_modification_source)`  | filtre fraîcheur               |
| raw_leads   | `GIN(donnees_brutes)`         | recherche JSONB                |
| clean_leads | `UNIQUE(siren)`               | contrainte métier + upsert     |
| clean_leads | `(siret)`                     | recherche par SIRET            |
| clean_leads | `(date_modification_source)`  | détection des nouveaux         |
| clean_leads | `GIN(appels_offres)`          | recherche dans les AO          |

---

## Changements vs v1

| Élément                  | v1                        | v2                              |
|--------------------------|---------------------------|---------------------------------|
| Export Excel             | ✅ généré                  | ❌ supprimé                      |
| Stockage                 | fichiers JSON + Excel     | PostgreSQL uniquement           |
| DAGs                     | PythonOperator classique  | TaskFlow API (@task)            |
| Airflow                  | non précisé               | 2.8.1 explicite                 |
| Logique incrémentale     | watermark basique         | fraîcheur par champ             |
| Fusion SIREN/SIRET       | absente                   | merge + déduplication SQL       |
| Enrichissement JSONB     | partiel                   | routing par périmètre complet   |
| Table raw_leads          | absente                   | présente (staging idempotent)   |
| API FastAPI              | trigger + export          | trigger + lecture PostgreSQL    |

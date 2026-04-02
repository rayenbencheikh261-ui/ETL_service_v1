CREATE EXTENSION IF NOT EXISTS "pgcrypto";

DROP TABLE IF EXISTS clean_leads CASCADE;
DROP TABLE IF EXISTS raw_leads CASCADE;
DROP TABLE IF EXISTS sync_state CASCADE;

CREATE TABLE raw_leads (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    source VARCHAR(50) NOT NULL,
    source_id VARCHAR(255) NOT NULL,

    siren VARCHAR(9),
    siret VARCHAR(14),

    nom TEXT,
    secteur_activite TEXT,
    forme_juridique VARCHAR(150),
    ville VARCHAR(150),
    code_postal VARCHAR(30),
    pays VARCHAR(100),
    num_tel VARCHAR(50),

    taille_entrep VARCHAR(50),
    categorie_entreprise VARCHAR(100),

    nb_locaux INTEGER,
    ca NUMERIC(18,2),

    date_creation_entreprise DATE,

    donnees_brutes JSONB NOT NULL DEFAULT '{}'::jsonb,
    sources_champs JSONB NOT NULL DEFAULT '{}'::jsonb,

    date_modification_source TIMESTAMP,
    run_id VARCHAR(255),

    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_raw_source_source_id UNIQUE (source, source_id)
);

CREATE TABLE clean_leads (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    canonical_key VARCHAR(255) UNIQUE,

    source VARCHAR(50),
    source_id VARCHAR(255),

    siren VARCHAR(9),
    siret VARCHAR(14),

    nom TEXT,
    secteur_activite TEXT,
    forme_juridique VARCHAR(150),
    ville VARCHAR(150),
    code_postal VARCHAR(30),
    pays VARCHAR(100),
    num_tel VARCHAR(50),

    taille_entrep VARCHAR(50),
    categorie_entreprise VARCHAR(100),

    nb_locaux INTEGER,
    ca NUMERIC(18,2),

    date_creation_entreprise DATE,

    donnees_brutes JSONB NOT NULL DEFAULT '{}'::jsonb,
    sources_champs JSONB NOT NULL DEFAULT '{}'::jsonb,

    date_modification_source TIMESTAMP,
    date_modification TIMESTAMP NOT NULL DEFAULT NOW(),
    last_run_id VARCHAR(255),

    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE sync_state (
    source VARCHAR(50) PRIMARY KEY,
    last_successful_sync TIMESTAMP,
    last_run_id VARCHAR(255),
    status VARCHAR(50),
    records_processed INTEGER DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_raw_leads_source ON raw_leads(source);
CREATE INDEX idx_raw_leads_source_id ON raw_leads(source_id);
CREATE INDEX idx_raw_leads_siren ON raw_leads(siren);
CREATE INDEX idx_raw_leads_siret ON raw_leads(siret);
CREATE INDEX idx_raw_leads_date_modification_source ON raw_leads(date_modification_source);
CREATE INDEX idx_raw_leads_run_id ON raw_leads(run_id);
CREATE INDEX idx_raw_leads_donnees_brutes_gin ON raw_leads USING GIN(donnees_brutes);
CREATE INDEX idx_raw_leads_sources_champs_gin ON raw_leads USING GIN(sources_champs);

CREATE INDEX idx_clean_leads_canonical_key ON clean_leads(canonical_key);
CREATE INDEX idx_clean_leads_source ON clean_leads(source);
CREATE INDEX idx_clean_leads_source_id ON clean_leads(source_id);
CREATE INDEX idx_clean_leads_siren ON clean_leads(siren);
CREATE INDEX idx_clean_leads_siret ON clean_leads(siret);
CREATE INDEX idx_clean_leads_date_modification_source ON clean_leads(date_modification_source);
CREATE INDEX idx_clean_leads_date_modification ON clean_leads(date_modification);
CREATE INDEX idx_clean_leads_donnees_brutes_gin ON clean_leads USING GIN(donnees_brutes);
CREATE INDEX idx_clean_leads_sources_champs_gin ON clean_leads USING GIN(sources_champs);
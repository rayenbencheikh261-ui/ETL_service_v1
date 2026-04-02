-- =============================================================================
-- ETL Pipeline - Requêtes métier
-- Merge SIREN/SIRET, Upsert, Déduplication
-- =============================================================================


-- =============================================================================
-- 1. UPSERT clean_leads depuis raw_leads
--    Stratégie : les données les plus récentes gagnent
--    Enrichissement : compléter les champs manquants
-- =============================================================================

-- Upsert BOAMP → clean_leads
INSERT INTO clean_leads (
    siren,
    siret,
    nom,
    adresse,
    code_postal,
    ville,
    pays,
    adresse_email,
    num_tel,
    forme_juridique,
    secteur_activite,
    date_modification_source,
    appels_offres,
    sources,
    sources_ids
)
SELECT
    r.siren,
    r.siret,
    r.nom,
    NULL AS adresse,                  -- BOAMP ne fournit pas l'adresse complète
    r.code_postal,
    r.ville,
    COALESCE(r.pays, 'France'),
    r.adresse_email,
    r.num_tel,
    r.forme_juridique,
    r.secteur_activite,
    r.date_modification_source,
    jsonb_build_array(jsonb_build_object(
        'id_avis',       r.source_id,
        'besoin',        r.besoin,
        'date_limite',   r.date_limite,
        'titulaire',     r.titulaire,
        'nature',        r.nature,
        'lien_offre',    r.lien_offre,
        'date_maj',      r.date_modification_source
    )) AS appels_offres,
    r.sources_champs,
    jsonb_build_object('BOAMP', r.source_id)
FROM raw_leads r
WHERE
    r.source = 'BOAMP'
    AND r.run_id = :run_id
    -- Fraîcheur : seulement si plus récent que ce qu'on a déjà
    AND (
        r.siren IS NOT NULL OR r.siret IS NOT NULL
    )
ON CONFLICT (siren) DO UPDATE SET
    -- Mettre à jour seulement si la source est plus fraîche
    siret              = CASE WHEN EXCLUDED.date_modification_source > clean_leads.date_modification_source
                              THEN COALESCE(EXCLUDED.siret, clean_leads.siret)
                              ELSE clean_leads.siret END,
    nom                = CASE WHEN EXCLUDED.date_modification_source > clean_leads.date_modification_source
                              THEN COALESCE(EXCLUDED.nom, clean_leads.nom)
                              ELSE clean_leads.nom END,
    adresse_email      = COALESCE(clean_leads.adresse_email, EXCLUDED.adresse_email),
    num_tel            = COALESCE(clean_leads.num_tel, EXCLUDED.num_tel),
    ville              = COALESCE(clean_leads.ville, EXCLUDED.ville),
    code_postal        = COALESCE(clean_leads.code_postal, EXCLUDED.code_postal),
    forme_juridique    = COALESCE(clean_leads.forme_juridique, EXCLUDED.forme_juridique),
    secteur_activite   = COALESCE(clean_leads.secteur_activite, EXCLUDED.secteur_activite),
    -- Fusion du tableau appels_offres : ajouter sans doublon sur id_avis
    appels_offres      = (
        SELECT jsonb_agg(DISTINCT elem)
        FROM (
            SELECT jsonb_array_elements(clean_leads.appels_offres) AS elem
            UNION ALL
            SELECT jsonb_array_elements(EXCLUDED.appels_offres) AS elem
        ) combined
        WHERE NOT EXISTS (
            SELECT 1
            FROM jsonb_array_elements(clean_leads.appels_offres) existing
            WHERE existing->>'id_avis' = elem->>'id_avis'
              AND existing->>'id_avis' IS NOT NULL
        )
    ),
    sources            = clean_leads.sources || EXCLUDED.sources,
    sources_ids        = clean_leads.sources_ids || EXCLUDED.sources_ids,
    date_modification_source = GREATEST(clean_leads.date_modification_source, EXCLUDED.date_modification_source),
    date_modification  = NOW(),
    updated_at         = NOW();


-- =============================================================================
-- 2. UPSERT DataGouv → clean_leads
-- =============================================================================

INSERT INTO clean_leads (
    siren,
    nom,
    adresse,
    code_postal,
    ville,
    pays,
    forme_juridique,
    secteur_activite,
    taille_entrep,
    categorie_entreprise,
    nb_locaux,
    ca,
    date_creation_entreprise,
    date_modification_source,
    sources,
    sources_ids
)
SELECT
    r.siren,
    r.nom,
    NULL AS adresse,
    r.code_postal::VARCHAR,
    r.ville,
    COALESCE(r.pays, 'France'),
    r.forme_juridique,
    r.secteur_activite,
    r.taille_entrep,
    r.categorie_entreprise,
    r.nb_locaux,
    r.ca,
    r.date_creation_entreprise,
    r.date_modification_source,
    r.sources_champs,
    jsonb_build_object('DATAGOUV', r.siren)
FROM raw_leads r
WHERE
    r.source = 'DATAGOUV'
    AND r.run_id = :run_id
    AND r.siren IS NOT NULL
ON CONFLICT (siren) DO UPDATE SET
    nom                      = CASE WHEN EXCLUDED.date_modification_source > clean_leads.date_modification_source
                                    THEN COALESCE(EXCLUDED.nom, clean_leads.nom)
                                    ELSE clean_leads.nom END,
    adresse                  = COALESCE(clean_leads.adresse, EXCLUDED.adresse),
    code_postal              = COALESCE(clean_leads.code_postal, EXCLUDED.code_postal),
    ville                    = COALESCE(clean_leads.ville, EXCLUDED.ville),
    forme_juridique          = COALESCE(clean_leads.forme_juridique, EXCLUDED.forme_juridique),
    secteur_activite         = COALESCE(clean_leads.secteur_activite, EXCLUDED.secteur_activite),
    taille_entrep            = COALESCE(EXCLUDED.taille_entrep, clean_leads.taille_entrep),
    categorie_entreprise     = COALESCE(EXCLUDED.categorie_entreprise, clean_leads.categorie_entreprise),
    nb_locaux                = COALESCE(EXCLUDED.nb_locaux, clean_leads.nb_locaux),
    ca                       = COALESCE(EXCLUDED.ca, clean_leads.ca),
    date_creation_entreprise = COALESCE(clean_leads.date_creation_entreprise, EXCLUDED.date_creation_entreprise),
    sources                  = clean_leads.sources || EXCLUDED.sources,
    sources_ids              = clean_leads.sources_ids || EXCLUDED.sources_ids,
    date_modification_source = GREATEST(clean_leads.date_modification_source, EXCLUDED.date_modification_source),
    date_modification        = NOW(),
    updated_at               = NOW();


-- =============================================================================
-- 3. FUSION SIREN/SIRET
--    Consolide les doublons : même SIREN → garder 1 seule ligne
-- =============================================================================

WITH duplicates AS (
    SELECT
        siren,
        MIN(id::text)::uuid AS keep_id,        -- garder le plus ancien (premier inséré)
        COUNT(*) AS nb
    FROM clean_leads
    WHERE siren IS NOT NULL
    GROUP BY siren
    HAVING COUNT(*) > 1
),
merged AS (
    -- Pour chaque groupe de doublons, construire la ligne fusionnée
    SELECT
        d.keep_id,
        -- Garder le nom du plus récent
        (ARRAY_AGG(cl.nom ORDER BY cl.date_modification_source DESC NULLS LAST))[1] AS nom,
        -- Compléter les champs manquants (COALESCE sur les non-NULL)
        (ARRAY_AGG(cl.adresse_email ORDER BY cl.adresse_email NULLS LAST))[1]       AS adresse_email,
        (ARRAY_AGG(cl.num_tel ORDER BY cl.num_tel NULLS LAST))[1]                   AS num_tel,
        (ARRAY_AGG(cl.ville ORDER BY cl.ville NULLS LAST))[1]                       AS ville,
        (ARRAY_AGG(cl.code_postal ORDER BY cl.code_postal NULLS LAST))[1]           AS code_postal,
        (ARRAY_AGG(cl.forme_juridique ORDER BY cl.forme_juridique NULLS LAST))[1]   AS forme_juridique,
        (ARRAY_AGG(cl.secteur_activite ORDER BY cl.secteur_activite NULLS LAST))[1] AS secteur_activite,
        (ARRAY_AGG(cl.taille_entrep ORDER BY cl.taille_entrep NULLS LAST))[1]       AS taille_entrep,
        (ARRAY_AGG(cl.ca ORDER BY cl.ca DESC NULLS LAST))[1]                        AS ca,
        -- Fusionner les JSONB
        jsonb_agg(DISTINCT ao) FILTER (WHERE ao IS NOT NULL)                        AS all_appels,
        (SELECT jsonb_object_agg(key, value)
         FROM (SELECT jsonb_each(cl2.sources) FROM clean_leads cl2
               WHERE cl2.siren = d.siren) t(key, value))                            AS sources_merged,
        MAX(cl.date_modification_source)                                             AS date_mod_max
    FROM duplicates d
    JOIN clean_leads cl ON cl.siren = d.siren
    LEFT JOIN LATERAL jsonb_array_elements(cl.appels_offres) ao ON TRUE
    GROUP BY d.keep_id, d.siren
)
UPDATE clean_leads cl
SET
    nom                      = m.nom,
    adresse_email            = m.adresse_email,
    num_tel                  = m.num_tel,
    ville                    = m.ville,
    code_postal              = m.code_postal,
    forme_juridique          = m.forme_juridique,
    secteur_activite         = m.secteur_activite,
    taille_entrep            = m.taille_entrep,
    ca                       = m.ca,
    appels_offres            = COALESCE(m.all_appels, '[]'::jsonb),
    sources                  = COALESCE(m.sources_merged, '{}'::jsonb),
    date_modification_source = m.date_mod_max,
    updated_at               = NOW()
FROM merged m
WHERE cl.id = m.keep_id;

-- Supprimer les doublons (garder seulement keep_id)
DELETE FROM clean_leads
WHERE id IN (
    SELECT cl.id
    FROM clean_leads cl
    JOIN (
        SELECT siren, MIN(id::text)::uuid AS keep_id
        FROM clean_leads
        WHERE siren IS NOT NULL
        GROUP BY siren
        HAVING COUNT(*) > 1
    ) d ON cl.siren = d.siren
    WHERE cl.id != d.keep_id
);


-- =============================================================================
-- 4. DÉDUPLICATION TECHNIQUE raw_leads
--    Supprimer les entrées raw doublons (même source_id + source)
-- =============================================================================

DELETE FROM raw_leads
WHERE id NOT IN (
    SELECT MIN(id::text)::uuid
    FROM raw_leads
    WHERE source_id IS NOT NULL
    GROUP BY source, source_id
);


-- =============================================================================
-- 5. FILTRAGE DONNÉES FRAÎCHES
--    Retourner uniquement les leads modifiés depuis la dernière sync
-- =============================================================================

SELECT cl.*
FROM clean_leads cl
JOIN sync_state ss ON ss.source = :source
WHERE cl.date_modification_source > ss.last_sync
ORDER BY cl.date_modification_source DESC;


-- =============================================================================
-- 6. MISE À JOUR SYNC STATE
-- =============================================================================

INSERT INTO sync_state (source, last_sync, last_run_id, nb_raw_inseres, nb_clean_upserted, statut, updated_at)
VALUES (:source, :last_sync, :run_id, :nb_raw, :nb_clean, 'OK', NOW())
ON CONFLICT (source) DO UPDATE SET
    last_sync         = EXCLUDED.last_sync,
    last_run_id       = EXCLUDED.last_run_id,
    nb_raw_inseres    = EXCLUDED.nb_raw_inseres,
    nb_clean_upserted = EXCLUDED.nb_clean_upserted,
    statut            = EXCLUDED.statut,
    updated_at        = NOW();

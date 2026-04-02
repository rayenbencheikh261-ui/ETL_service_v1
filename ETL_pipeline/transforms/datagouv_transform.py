"""
Transformations DataGouv/Sirene — ETL Pipeline v2
Normalisation vers raw_leads
"""
import logging
from datetime import datetime
from typing import Optional

logger = logging.getLogger(__name__)


def transform_datagouv(raw_records: list[dict]) -> list[dict]:
    """
    Transforme les enregistrements bruts DataGouv en dicts prêts pour raw_leads.
    """
    results = []
    for r in raw_records:
        try:
            record = _transform_one(r)
            if record:
                results.append(record)
        except Exception as e:
            logger.warning(f"[DATAGOUV TRANSFORM] Erreur sur {r.get('siren','?')} : {e}")
    logger.info(f"[DATAGOUV TRANSFORM] {len(results)}/{len(raw_records)} enregistrements transformés")
    return results


def _transform_one(r: dict) -> Optional[dict]:
    """Transforme un enregistrement DataGouv brut."""
    siren = r.get("siren")
    if not siren:
        return None

    nom               = r.get("nom_complet")
    etat              = r.get("etat_administratif")
    code_juridique    = r.get("nature_juridique")
    activite          = r.get("activite_principale")
    taille_globale    = r.get("tranche_effectif_salarie")
    categorie         = r.get("categorie_entreprise")
    nb_locaux         = r.get("nombre_etablissements_ouverts")
    date_creation_str = r.get("date_creation")
    date_maj_str      = r.get("date_mise_a_jour") or r.get("date_mise_a_jour_insee")

    # Siège social
    siege = r.get("siege", {}) or {}
    adresse     = siege.get("adresse")
    code_postal = siege.get("code_postal")
    ville       = siege.get("libelle_commune")
    siret_siege = siege.get("siret")

    # Finances — prendre la dernière année disponible
    ca = None
    finances = r.get("finances", {}) or {}
    if finances:
        try:
            derniere_annee = sorted(finances.keys())[-1]
            ca = finances[derniere_annee].get("ca")
        except (IndexError, AttributeError):
            pass

    # Nettoyage code postal
    try:
        cp_propre = str(int(code_postal)) if code_postal else None
    except (ValueError, TypeError):
        cp_propre = str(code_postal) if code_postal else None

    # Dates
    date_creation  = _parse_date(date_creation_str)
    date_maj       = _parse_date(date_maj_str)

    sources_champs = {
        "siren":              "DATAGOUV" if siren         else None,
        "nom":                "DATAGOUV" if nom           else None,
        "secteur_activite":   "DATAGOUV" if activite      else None,
        "forme_juridique":    "DATAGOUV" if code_juridique else None,
        "ville":              "DATAGOUV" if ville         else None,
        "code_postal":        "DATAGOUV" if code_postal   else None,
        "taille_entrep":      "DATAGOUV" if taille_globale else None,
        "categorie_entreprise":"DATAGOUV" if categorie    else None,
        "nb_locaux":          "DATAGOUV" if nb_locaux     else None,
        "ca":                 "DATAGOUV" if ca            else None,
    }

    return {
        "source":                    "DATAGOUV",
        "source_id":                 siren,
        "siren":                     siren,
        "siret":                     siret_siege,
        "nom":                       nom,
        "secteur_activite":          activite,
        "forme_juridique":           code_juridique,
        "ville":                     ville,
        "code_postal":               cp_propre,
        "pays":                      "France",
        "taille_entrep":             taille_globale,
        "categorie_entreprise":      categorie,
        "nb_locaux":                 int(nb_locaux) if nb_locaux else None,
        "ca":                        int(ca) if ca else None,
        "date_creation_entreprise":  date_creation.date() if date_creation else None,
        "date_modification_source":  date_maj,
        "donnees_brutes":            r,
        "sources_champs":            sources_champs,
    }


def _parse_date(value) -> Optional[datetime]:
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    formats = [
        "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%d",
    ]
    for fmt in formats:
        try:
            return datetime.strptime(str(value), fmt)
        except ValueError:
            continue
    return None

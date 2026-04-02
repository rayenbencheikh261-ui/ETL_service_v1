"""
Transformations BOAMP — ETL Pipeline v2
Extraction JSONB + normalisation vers raw_leads
"""
import json
import logging
from datetime import datetime
from typing import Optional

logger = logging.getLogger(__name__)


# =============================================================================
# POINT D'ENTRÉE PRINCIPAL
# =============================================================================

def transform_boamp(raw_records: list[dict]) -> list[dict]:
    """
    Transforme les enregistrements bruts BOAMP en dicts prêts pour raw_leads.
    Inclut l'enrichissement JSONB selon le périmètre (DIRECTIVE, FNSimple, MAPA).
    """
    results = []
    for r in raw_records:
        try:
            record = _transform_one(r)
            if record:
                results.append(record)
        except Exception as e:
            logger.warning(f"[BOAMP TRANSFORM] Erreur sur enregistrement {r.get('id','?')} : {e}")
    logger.info(f"[BOAMP TRANSFORM] {len(results)}/{len(raw_records)} enregistrements transformés")
    return results


def _transform_one(r: dict) -> Optional[dict]:
    """Transforme un enregistrement BOAMP brut."""
    id_avis          = r.get("id") or r.get("idweb", "")
    client           = r.get("nomacheteur")
    objet            = r.get("objet")
    date_fin         = r.get("datelimitereponse")
    perimetre        = r.get("perimetre")
    raw_json_str     = r.get("donnees")
    url_avis         = r.get("url_avis")
    nature           = r.get("nature")
    date_parution    = r.get("dateparution")

    # Extraction titulaire
    titulaire_raw = r.get("titulaire")
    if isinstance(titulaire_raw, list):
        titulaire = str(titulaire_raw[0]) if titulaire_raw else None
    elif isinstance(titulaire_raw, dict):
        titulaire = str(titulaire_raw)
    else:
        titulaire = titulaire_raw

    # Parse JSONB
    if isinstance(raw_json_str, str) and raw_json_str.strip():
        try:
            donnees = json.loads(raw_json_str)
        except json.JSONDecodeError:
            donnees = {}
    else:
        donnees = raw_json_str or {}

    # ─────────────────────────────────────────────
    # ENRICHISSEMENT JSONB selon le périmètre
    # ─────────────────────────────────────────────
    siret = email = tel = ville = cp = secteur = forme_jur = None
    info_comp = None
    date_limite_ext = _parse_date(date_fin)

    if perimetre in ("DIRECTIVE-24", "DIRECTIVE-25", "AUTRE"):
        enrichi = _extraire_directive(donnees)
        siret        = enrichi.get("siret")
        email        = enrichi.get("email")
        tel          = enrichi.get("tel")
        ville        = enrichi.get("ville")
        cp           = enrichi.get("cp")
        secteur      = enrichi.get("secteur")
        forme_jur    = enrichi.get("forme_juridique")

    elif perimetre == "FNSimple":
        enrichi = _extraire_fnsimple(donnees)
        siret        = enrichi.get("siret")
        email        = enrichi.get("email")
        tel          = enrichi.get("tel")
        ville        = enrichi.get("ville")
        cp           = enrichi.get("cp")
        secteur      = enrichi.get("secteur")
        forme_jur    = enrichi.get("forme_juridique")
        info_comp    = enrichi.get("info_complementaire")
        if enrichi.get("date_limite"):
            date_limite_ext = _parse_date(enrichi["date_limite"])

    elif perimetre == "MAPA":
        enrichi = _extraire_mapa(donnees)
        email        = enrichi.get("email")
        tel          = enrichi.get("tel")
        ville        = enrichi.get("ville")
        if enrichi.get("date_limite"):
            date_limite_ext = _parse_date(enrichi["date_limite"])

    # Traçabilité sources
    sources_champs = {
        "nom":                "BOAMP" if client   else None,
        "siret":              "BOAMP" if siret    else None,
        "secteur_activite":   "BOAMP" if secteur  else None,
        "forme_juridique":    "BOAMP" if forme_jur else None,
        "ville":              "BOAMP" if ville    else None,
        "code_postal":        "BOAMP" if cp       else None,
        "adresse_email":      "BOAMP" if email    else None,
        "num_tel":            "BOAMP" if tel      else None,
        "besoin":             "BOAMP" if objet    else None,
        "lien_offre":         "BOAMP" if url_avis else None,
    }

    return {
        "source":                   "BOAMP",
        "source_id":                id_avis,
        "siren":                    siret[:9] if siret and len(siret) >= 9 else None,
        "siret":                    siret if siret and len(siret) == 14 else None,
        "nom":                      client,
        "secteur_activite":         secteur,
        "forme_juridique":          forme_jur,
        "ville":                    ville,
        "code_postal":              cp,
        "adresse_email":            email,
        "num_tel":                  tel,
        "pays":                     "France",
        "besoin":                   objet,
        "date_limite":              date_limite_ext,
        "titulaire":                titulaire,
        "nature":                   nature,
        "lien_offre":               url_avis,
        "info_complementaire":      info_comp,
        "donnees_brutes":           donnees,
        "sources_champs":           sources_champs,
        "date_modification_source": _parse_date(date_parution),
    }


# =============================================================================
# ENRICHISSEMENT JSONB PAR PÉRIMÈTRE
# =============================================================================

def _extraire_directive(donnees: dict) -> dict:
    """Extraction pour les appels d'offres en directives européennes."""
    result = {}
    try:
        # Chercher le bloc acheteur
        acheteur = (
            donnees.get("ND", {}).get("acheteur") or
            donnees.get("acheteur") or
            {}
        )
        if isinstance(acheteur, list):
            acheteur = acheteur[0] if acheteur else {}

        addr = acheteur.get("adresse", {}) or {}
        result["siret"]          = acheteur.get("siret") or acheteur.get("SIRET")
        result["email"]          = acheteur.get("email") or addr.get("email")
        result["tel"]            = acheteur.get("telephone") or addr.get("telephone")
        result["ville"]          = addr.get("ville") or addr.get("localite")
        result["cp"]             = addr.get("codePostal") or addr.get("code_postal")
        result["secteur"]        = donnees.get("secteurActivite") or donnees.get("code_cpv")
        result["forme_juridique"]= acheteur.get("formeJuridique")
    except Exception as e:
        logger.debug(f"[DIRECTIVE] Erreur extraction : {e}")
    return result


def _extraire_fnsimple(donnees: dict) -> dict:
    """Extraction pour les FNSimple (Formulaire National Simplifié)."""
    result = {}
    try:
        contact = donnees.get("contact", donnees.get("Contact", {})) or {}
        adresse = donnees.get("adresse", donnees.get("Adresse", {})) or {}

        result["siret"]              = donnees.get("siret") or donnees.get("SIRET")
        result["email"]              = contact.get("email") or contact.get("Email")
        result["tel"]                = contact.get("telephone") or contact.get("Telephone")
        result["ville"]              = adresse.get("ville") or adresse.get("Ville")
        result["cp"]                 = adresse.get("codePostal") or adresse.get("code_postal")
        result["secteur"]            = donnees.get("secteurActivite")
        result["forme_juridique"]    = donnees.get("formeJuridique")
        result["date_limite"]        = donnees.get("dateLimite") or donnees.get("DateLimite")
        result["info_complementaire"]= donnees.get("informationsComplementaires")
    except Exception as e:
        logger.debug(f"[FNSIMPLE] Erreur extraction : {e}")
    return result


def _extraire_mapa(donnees: dict) -> dict:
    """Extraction pour les MAPA (Marchés à procédure adaptée)."""
    result = {}
    try:
        contact = donnees.get("contact", donnees.get("Contact", {})) or {}
        adresse = donnees.get("adresse", donnees.get("Adresse", {})) or {}

        result["email"]       = contact.get("email") or contact.get("Email")
        result["tel"]         = contact.get("telephone") or contact.get("Telephone")
        result["ville"]       = adresse.get("ville") or adresse.get("Ville")
        result["date_limite"] = donnees.get("dateLimite") or donnees.get("DateLimite")
    except Exception as e:
        logger.debug(f"[MAPA] Erreur extraction : {e}")
    return result


# =============================================================================
# UTILITAIRES
# =============================================================================

def _parse_date(value) -> Optional[datetime]:
    """Convertit une date string en datetime."""
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    formats = [
        "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%d",
        "%d/%m/%Y",
    ]
    for fmt in formats:
        try:
            return datetime.strptime(str(value), fmt)
        except ValueError:
            continue
    logger.debug(f"[DATE] Format non reconnu : {value}")
    return None

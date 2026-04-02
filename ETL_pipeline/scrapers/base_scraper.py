"""
BaseScraper — ETL Pipeline v2
Classe de base HTTP avec retry, rate-limit, logging.
"""
import time
import logging
from abc import ABC, abstractmethod
from urllib.parse import unquote

import requests
from requests.exceptions import RequestException

logger = logging.getLogger(__name__)


class BaseScraper(ABC):
    """
    Classe parente pour tous les scrapers.
    Gère : HTTP, retry automatique sur 429, logging.
    """

    def __init__(self, nom_source: str = "Inconnu"):
        self.nom_source = nom_source
        self.session    = requests.Session()
        self.session.headers.update({
            "User-Agent": "ETL-Pipeline/2.0 (Data Engineering)",
            "Accept":     "application/json",
        })

    # ------------------------------------------------------------------ #
    #  COUCHE HTTP                                                         #
    # ------------------------------------------------------------------ #

    def fetch_data(
        self,
        url: str,
        params: dict = None,
        method: str = "GET",
        json_data: dict = None,
        retries: int = 4,
        skip_encoding: bool = False,
    ):
        """Appel HTTP sécurisé avec retry automatique sur 429."""
        logger.debug(f"[{self.nom_source}] {method} → {url}")

        for tentative in range(retries):
            try:
                if skip_encoding:
                    req  = requests.Request(method="GET", url=url, headers=dict(self.session.headers))
                    prep = self.session.prepare_request(req)
                    prep.url = url
                    response = self.session.send(prep)
                elif method.upper() == "GET":
                    response = self.session.get(url, params=params)
                elif method.upper() == "POST":
                    response = self.session.post(url, json=json_data)
                else:
                    raise ValueError(f"Méthode HTTP non gérée : {method}")

                logger.debug(f"[{self.nom_source}] URL: {unquote(response.url)}")
                response.raise_for_status()
                return response.json()

            except RequestException as e:
                status = None
                if hasattr(e, "response") and e.response is not None:
                    status = e.response.status_code

                if status == 429:
                    attente = 10 * (tentative + 1)
                    logger.warning(
                        f"[{self.nom_source}] Rate limit — attente {attente}s "
                        f"(tentative {tentative + 1}/{retries})"
                    )
                    time.sleep(attente)
                else:
                    logger.error(f"[{self.nom_source}] Erreur HTTP {status}: {e}")
                    return None

            except ValueError as e:
                logger.error(f"[{self.nom_source}] Réponse non-JSON : {e}")
                return None

        logger.error(f"[{self.nom_source}] Échec après {retries} tentatives.")
        return None

    # ------------------------------------------------------------------ #
    #  HOOKS ABSTRAITS                                                     #
    # ------------------------------------------------------------------ #

    @abstractmethod
    def source_scraping(self, *args, **kwargs) -> list[dict]:
        raise NotImplementedError

    @abstractmethod
    def data_extraction(self, raw) -> list[dict]:
        raise NotImplementedError

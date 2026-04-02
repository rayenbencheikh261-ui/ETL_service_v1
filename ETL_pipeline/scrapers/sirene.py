import time
from .base_scraper import BaseScraper
from .dataGouv import DataGouvService


class SireneService(BaseScraper):
    def __init__(self, token: str):
        super().__init__(nom_source="SIRENE_INSEE")
        self.source = DataGouvService()
        self.base_url = "https://api.insee.fr/api-sirene/3.11/siren"
        self.nombre_par_page = 200
        self.delai = 0.5

        self.session.headers.update({
            "X-INSEE-Api-Key-Integration": f"{token}",
            "Accept": "application/json;charset=utf-8;qs=1",
        })

    def source_scraping(self, date_sync) -> list[dict]:
        """
        Récupère les SIREN modifiés depuis date_sync via Sirene,
        puis enrichit via DataGouv pour obtenir les fiches complètes.
        """
        print(f"[{self.nom_source}] Sync depuis : {date_sync}")

        filtre = f"dateDernierTraitementUniteLegale:[{date_sync} TO *]"
        results = self._paginer(filtre)
        data = self.source.get_data_from_siren(results)
        return data

    def _paginer(self, filtre: str) -> list[dict]:
        resultats = []
        curseur = "*"
        total = None

        while True:
            url = (
                f"{self.base_url}"
                f"?q={filtre}"
                f"&nombre={self.nombre_par_page}"
                f"&curseur={curseur}"
                f"&champs=siren,dateDernierTraitementUniteLegale,"
                f"denominationUniteLegale,etatAdministratifUniteLegale"
            )

            data = self.fetch_data(url, skip_encoding=True)

            if data is None:
                print(f"[{self.nom_source}] Erreur, arrêt pagination.")
                break

            items = data.get("unitesLegales", [])
            if not items:
                print(f"[{self.nom_source}] Plus de données.")
                break

            resultats.extend(items)

            if total is None:
                total = data.get("header", {}).get("total", 0)
                print(f"[{self.nom_source}] {total} SIREN modifiés détectés")

            print(f"[{self.nom_source}] {len(resultats)}/{total} récupérés")

            if len(resultats) >= total:
                print(f"[{self.nom_source}] Pagination complète.")
                break

            curseur = data.get("header", {}).get("curseurSuivant")
            if not curseur:
                print(f"[{self.nom_source}] Fin de pagination.")
                break

            time.sleep(self.delai)

        return resultats

    def data_extraction(self, raw) -> list[dict]:
        """
        Méthode minimale pour respecter l'interface BaseScraper.
        La vraie transformation se fait dans transforms/datagouv_transform.py
        """
        if isinstance(raw, list):
            return raw
        return []
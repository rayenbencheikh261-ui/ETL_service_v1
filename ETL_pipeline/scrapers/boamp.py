from datetime import datetime
from .base_scraper import BaseScraper


class BoampService(BaseScraper):
    def __init__(self):
        super().__init__(nom_source="BOAMP")
        self.base_url = "https://boamp-datadila.opendatasoft.com/api/explore/v2.1/catalog/datasets/boamp/records"

    @staticmethod
    def defineFilter() -> str:
        codes_interet = ["186", "14", "453", "463", "454", "163"]
        codes_formatte = ",".join([f'"{c}"' for c in codes_interet])
        aujourdhui = datetime.now().strftime("%Y-%m-%d")
        filtre_boamp = f'descripteur_code IN ({codes_formatte}) AND datelimitereponse >= "{aujourdhui}"'
        return filtre_boamp

    def source_scraping(self, filtre: str, limite: int = 20) -> list[dict]:
        """
        Récupère les prospects bruts depuis l'API BOAMP.
        """
        params = {
            "limit": limite,
            "where": filtre,
            "order_by": "dateparution DESC",
        }

        data = self.fetch_data(self.base_url, params=params)
        if data:
            return data.get("results", [])
        return []

    def data_extraction(self, raw) -> list[dict]:
        """
        Méthode minimale pour respecter l'interface BaseScraper.
        La vraie transformation se fait dans transforms/boamp_transform.py
        """
        if isinstance(raw, list):
            return raw
        return []
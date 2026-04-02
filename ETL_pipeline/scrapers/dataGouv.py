import math
import time
from .base_scraper import BaseScraper


class DataGouvService(BaseScraper):
    def __init__(self):
        super().__init__(nom_source="API_GOUV_RECHERCHE")
        self.base_url = "https://recherche-entreprises.api.gouv.fr/search"
        self.per_page = 25
        self.delai = 2.0

    def _paginer(self, params: dict) -> list[dict]:
        resultats = []
        page = 1
        max_retries = 3
        total = 0

        while True:
            params_page = {**params, "page": page, "per_page": self.per_page}
            data = None

            for tentative in range(max_retries):
                data = self.fetch_data(self.base_url, params=params_page)
                if data is not None:
                    break
                print(f"[{self.nom_source}] Retry page {page} ({tentative + 1}/{max_retries})")
                time.sleep(10 * (tentative + 1))

            if data is None:
                print(f"[{self.nom_source}] Échec page {page} — arrêt pagination")
                break

            if page == 1:
                total = data.get("total_results", 0)
                if total == 0:
                    print(f"[{self.nom_source}] Aucun résultat trouvé")
                    break
                total_pages = math.ceil(total / self.per_page)
                print(f"[{self.nom_source}] {total} résultats — {total_pages} pages")

            items = data.get("results", [])
            if not items:
                break

            resultats.extend(items)
            print(f"[{self.nom_source}] page {page} — {len(resultats)}/{total}")

            if len(resultats) >= total:
                break

            page += 1
            time.sleep(self.delai)

        return resultats

    def source_scraping(self, filtre: list[dict]) -> list[dict]:
        """
        filtre = liste de dictionnaires de paramètres à envoyer à l'API.
        Exemple:
        [
          {"etat_administratif": "A", "activite_principale": "62.01Z"},
          {"q": "123456789"}
        ]
        """
        tous_les_resultats = []

        for params in filtre:
            resultats = self._paginer(params)
            tous_les_resultats.extend(resultats)
            time.sleep(self.delai)

        print(f"[{self.nom_source}] Total : {len(tous_les_resultats)} entreprises")
        return tous_les_resultats

    def get_data_from_siren(self, items: list[dict]) -> list[dict]:
        """
        Pour chaque SIREN détecté par Sirene, interroge DataGouv
        afin d'obtenir la fiche entreprise complète.
        """
        clean_data = []
        success_sirens = []
        failed_sirens = []

        for i, item in enumerate(items):
            siren = item.get("siren")
            if not siren:
                continue

            data = self.fetch_data(
                self.base_url,
                params={"q": siren, "per_page": 1}
            )

            if data and data.get("results"):
                resultats = data.get("results", [])
                clean_data.extend(resultats)
                success_sirens.append(siren)
            else:
                failed_sirens.append(siren)

            if (i + 1) % 50 == 0:
                print(f"[{self.nom_source}] {i + 1}/{len(items)} enrichis")

            time.sleep(self.delai)

        print("\n" + "=" * 50)
        print(f"[{self.nom_source}] BILAN ENRICHISSEMENT")
        print(f"Succès : {len(success_sirens)}")
        if failed_sirens:
            print(f"Échecs : {len(failed_sirens)}")
        print("=" * 50 + "\n")

        return clean_data

    def data_extraction(self, raw) -> list[dict]:
        """
        Méthode minimale pour respecter l'interface BaseScraper.
        La vraie transformation se fait dans transforms/datagouv_transform.py
        """
        if isinstance(raw, list):
            return raw
        return []
# Pilotage électrique régional · Microsoft Fabric de bout en bout

Pipeline de données complet sur **Microsoft Fabric**, alimenté chaque jour par les données publiques **éCO2mix de RTE** (consommation, production par filière et échanges d'électricité des 12 régions de France métropolitaine, depuis 2013).

> Données réelles et publiques : [ODRÉ / RTE, éCO2mix régional](https://odre.opendatasoft.com/explore/dataset/eco2mix-regional-cons-def/) (licence Etalab 2.0).

![Page de synthèse du rapport Power BI](docs/captures/p1_synthese.png)

## Ce que montre le projet

| Étape du cycle de vie | Ce qui est fait | Où |
|---|---|---|
| **Ingestion** | Appel de l'API ODRÉ, dépôt brut en Parquet dans OneLake, un dossier daté par chargement, journal des chargements | `notebooks_src/01_ingestion_bronze.py` |
| **Nettoyage** | PySpark : typage, retrait des créneaux vides, passage du pas de 15 min au pas de 30 min, priorité à la donnée définitive, écriture **MERGE** Delta incrémentale | `notebooks_src/02_silver.py` |
| **Qualité** | Doublons, valeurs aberrantes, complétude (48 demi-heures attendues par région et par jour), détection des trous de couverture | `notebooks_src/02_silver.py` |
| **Modélisation** | Schéma en étoile (2 faits, 3 dimensions), conversion MW → MWh, calendrier avec jours fériés français | `notebooks_src/03_gold.py` |
| **Modèle sémantique** | **Direct Lake** (lecture directe des tables Delta, sans import), relations, mesures DAX (couverture, part renouvelable, pointe, N-1, complétude) | `powerbi/sm_energie.SemanticModel` (TMDL) |
| **Restitution** | Rapport Power BI de 5 pages : synthèse, régions, mix, profils de charge, qualité des données | `powerbi/Energie.Report` (PBIR) |
| **Industrialisation** | Notebook d'orchestration (`runMultiple`), planification quotidienne à 06:30, déploiement par l'API REST Fabric depuis ce dépôt | `notebooks_src/00_orchestration.py`, `deploiement/` |

## Architecture

```
API ODRÉ (RTE éCO2mix)
   │  Parquet, 2,9 M lignes d'historique + temps réel
   ▼
BRONZE  Files/bronze/<jeu>/date_chargement=AAAA-MM-JJ/      brut, immuable
   ▼  PySpark
SILVER  silver_eco2mix_30min (Delta, MERGE)                 1 ligne = région × demi-heure
        qualite_couverture, qualite_controles, journal_chargements
   ▼
GOLD    fait_energie_heure, fait_production_filiere          MWh, heure de Paris
        dim_date, dim_region, dim_filiere
   ▼  Direct Lake
MODÈLE  sm_energie (mesures DAX)  ──►  RAPPORT Power BI (5 pages)

Orchestration : 00_orchestration (bronze → silver → gold → recadrage du modèle), chaque jour à 06:30
```

## Quelques résultats (2013 → décembre 2026)

- **~440 TWh** consommés par an en France métropolitaine (hors Corse), production **13 à 22 % au-dessus** de la consommation selon les années : le pays exporte.
- **Forts contrastes régionaux** : le Centre-Val de Loire produit **4 fois** ce qu'il consomme (nucléaire), l'Île-de-France **5 %** seulement de ses besoins.
- **Renouvelables** : environ 23 % de la production sur la période, plus de 70 % en Bretagne ou en Bourgogne-Franche-Comté, mais sur de faibles volumes.
- **Qualité** : la page dédiée révèle un **trou de deux mois** (septembre-octobre 2026) pour 10 régions, entre la fin de l'historique consolidé publié par RTE et le début du flux temps réel. Il est signalé, pas masqué.

| Bilan par région | Mix de production |
|---|---|
| ![Bilan par région](docs/captures/p2_regions.png) | ![Mix de production](docs/captures/p3_mix.png) |
| **Qualité des données** | **Tables du Lakehouse** |
| ![Qualité des données](docs/captures/p5_qualite.png) | ![Tables du Lakehouse](docs/captures/lakehouse.png) |

## Choix techniques expliqués

- **Pourquoi garder une zone bronze brute ?** Pour pouvoir tout recalculer si une règle de nettoyage change, sans rappeler l'API, et garder la trace de ce que la source a réellement envoyé.
- **Pourquoi un MERGE plutôt qu'un écrasement ?** RTE révise les données temps réel puis publie les données définitives : le MERGE remplace une valeur temps réel par la définitive, sans jamais faire l'inverse.
- **Pourquoi l'heure UTC comme clé ?** Au changement d'heure, l'heure locale 02:00 à 03:00 existe deux fois (ou pas du tout). L'UTC est sans ambiguïté ; l'heure de Paris est ajoutée pour l'analyse.
- **Pourquoi Direct Lake ?** Le modèle lit les fichiers Delta de OneLake sans copie : pas d'actualisation lourde, des données à jour dès la fin du pipeline.
- **MW ou MWh ?** RTE publie des puissances moyennes (MW) par demi-heure ; l'énergie d'une demi-heure vaut P × 0,5 MWh. La pointe horaire est une énergie horaire en MWh, donc une puissance moyenne sur l'heure.

## Reproduire

1. Créer un espace de travail Fabric (capacité d'évaluation possible) et un Lakehouse `lh_energie`.
2. Dans un notebook de cet espace, exécuter :
   ```python
   import requests
   U = "https://raw.githubusercontent.com/frederic-agbodjete/energie-fabric/main/deploiement/"
   A_EXECUTER = ["00_orchestration"]
   for f in ["deployer.py", "executer.py", "publier_bi.py", "planifier.py"]:
       exec(requests.get(U + f).text, globals())
   ```
   Les notebooks sont créés, le pipeline tourne (environ 10 minutes), puis le modèle sémantique et le rapport sont publiés et la planification quotidienne est activée.

> Les identifiants du Lakehouse dans `notebooks/*.ipynb` sont ceux de mon espace de travail : régénérez-les avec `python notebooks_src/vers_ipynb.py notebooks_src notebooks` après avoir adapté `WS` et `LH`.

## Arborescence

```
notebooks_src/   code source des notebooks (Python, cellules « # %% »)
notebooks/       mêmes notebooks au format .ipynb Fabric
powerbi/         modèle sémantique (TMDL) et rapport (PBIR), générés par scripts/generer_powerbi.py
deploiement/     scripts de déploiement, d'exécution et de planification (API REST Fabric)
docs/captures/   captures d'écran du rapport et du Lakehouse dans Fabric
CADRAGE.md       note de cadrage : questions métier, sources, problèmes de qualité, plan
```

---
Frédéric Agbodjete · [LinkedIn](https://www.linkedin.com/in/fr%C3%A9deric-agbodjete) · [Portfolio](https://frederic-agbodjete.github.io)

# %% [markdown]
# # 01 · Ingestion en bronze
#
# Télécharge les données éCO2mix régionales de RTE depuis l'API publique ODRÉ et les dépose **telles quelles**
# dans la zone bronze du Lakehouse, dans un dossier daté par chargement.
#
# | Jeu de données | Contenu | Stratégie |
# |---|---|---|
# | `eco2mix-regional-cons-def` | historique consolidé et définitif depuis 2013, au pas de 30 min | rechargé une fois par semaine (RTE consolide les mois récents au fil de l'eau) |
# | `eco2mix-regional-tr` | données temps réel depuis le 1er novembre 2026, au pas de 15 min | rechargé à chaque exécution (RTE révise les dernières valeurs) |
#
# Pourquoi garder le brut ? Si une règle de nettoyage change, on peut tout recalculer sans rappeler l'API,
# et on garde la trace de ce que la source a réellement envoyé.

# %%
import datetime as dt
import os

import requests

BASE = "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets"
RACINE = "/lakehouse/default/Files/bronze"
AUJOURDHUI = dt.date.today().isoformat()
JEUX = {
    "eco2mix_def": {"dataset": "eco2mix-regional-cons-def", "frequence_jours": 7},
    "eco2mix_tr": {"dataset": "eco2mix-regional-tr", "frequence_jours": 0},
}


def derniers_chargements(dossier):
    """Dates des chargements déjà présents (dossiers date_chargement=AAAA-MM-JJ)."""
    if not os.path.isdir(dossier):
        return []
    return sorted(d.split("=")[1] for d in os.listdir(dossier) if d.startswith("date_chargement="))


def telecharger(dataset, destination):
    """Export Parquet complet du jeu de données, écrit en streaming."""
    os.makedirs(os.path.dirname(destination), exist_ok=True)
    url = f"{BASE}/{dataset}/exports/parquet"
    with requests.get(url, stream=True, timeout=900) as reponse:
        reponse.raise_for_status()
        with open(destination, "wb") as fichier:
            for bloc in reponse.iter_content(chunk_size=1 << 20):
                fichier.write(bloc)
    return os.path.getsize(destination)

# %%
journal = []
for nom, cfg in JEUX.items():
    dossier = f"{RACINE}/{nom}"
    deja = derniers_chargements(dossier)
    age = (dt.date.today() - dt.date.fromisoformat(deja[-1])).days if deja else None
    if deja and age is not None and age < cfg["frequence_jours"]:
        print(f"{nom} : chargement du {deja[-1]} encore récent ({age} j), on le garde.")
        continue
    cible = f"{dossier}/date_chargement={AUJOURDHUI}/{cfg['dataset']}.parquet"
    octets = telecharger(cfg["dataset"], cible)
    lignes = spark.read.parquet(cible.replace("/lakehouse/default/", "")).count()
    print(f"{nom} : {lignes:,} lignes, {octets / 1e6:.1f} Mo -> {cible}")
    journal.append((dt.datetime.utcnow(), "bronze", nom, lignes, octets))

# %% [markdown]
# ## Journal des chargements
# Chaque exécution ajoute une ligne par fichier téléchargé : c'est la base de la page « Qualité des données ».

# %%
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

schema_journal = StructType([
    StructField("horodatage_utc", TimestampType()),
    StructField("etape", StringType()),
    StructField("objet", StringType()),
    StructField("lignes", LongType()),
    StructField("octets", LongType()),
])
if journal:
    spark.createDataFrame(journal, schema_journal).write.mode("append").format("delta").saveAsTable("journal_chargements")
if spark.catalog.tableExists("journal_chargements"):
    display(spark.table("journal_chargements").orderBy("horodatage_utc", ascending=False).limit(10))

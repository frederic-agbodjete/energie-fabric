# %% [markdown]
# # 02 · Nettoyage et unification en silver
#
# Produit une table Delta unique, **`silver_eco2mix_30min`** : une ligne par région et par demi-heure, de 2013 à hier.
#
# Problèmes traités, constatés sur les vraies données :
# 1. **Créneaux vides** : le jeu temps réel contient les créneaux de la journée à venir, sans aucune mesure. On les retire.
# 2. **Deux granularités** : 30 min pour l'historique, 15 min pour le temps réel. On ramène le temps réel à 30 min
#    (moyenne des deux quarts d'heure) et on ne garde que les demi-heures complètes.
# 3. **Deux sources qui se recouvrent** : quand une demi-heure existe dans les deux, la donnée **définitive** l'emporte.
# 4. **Données révisées** : un MERGE met à jour les lignes temps réel déjà chargées, sans jamais écraser une donnée définitive.
# 5. **Heure UTC** : on garde l'horodatage UTC comme clé (pas d'ambiguïté au changement d'heure)
#    et on ajoute l'heure de Paris pour l'analyse.
# 6. **Colonnes parasites** (`column_30`, `column_68`) et colonnes propres à une seule source : écartées.

# %%
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")
CIBLE = "silver_eco2mix_30min"
MESURES = ["consommation", "thermique", "nucleaire", "eolien", "solaire", "hydraulique", "pompage",
           "bioenergies", "ech_physiques", "stockage_batterie", "destockage_batterie"]


def dernier_chargement(nom):
    dossiers = sorted(f.name for f in notebookutils.fs.ls(f"Files/bronze/{nom}") if f.name.startswith("date_chargement="))
    return f"Files/bronze/{nom}/{dossiers[-1]}"


def preparer(df, source):
    """Sélection, typage et retrait des créneaux sans aucune mesure."""
    df = df.select(
        F.col("code_insee_region").cast("int").alias("code_region"),
        F.trim("libelle_region").alias("region"),
        F.col("date_heure").cast("timestamp").alias("horodatage_utc"),
        *[F.col(m).cast("double").alias(m) for m in MESURES],
    )
    return df.where(F.coalesce(*[F.col(m) for m in MESURES]).isNotNull()).withColumn("source", F.lit(source))

# %%
brut_def = spark.read.parquet(dernier_chargement("eco2mix_def"))
brut_tr = spark.read.parquet(dernier_chargement("eco2mix_tr"))
print("Historique brut :", brut_def.count(), "lignes | Temps réel brut :", brut_tr.count(), "lignes")

definitif = preparer(brut_def, "definitif")
temps_reel_15 = preparer(brut_tr, "temps_reel")
print("Créneaux temps réel vides retirés :", brut_tr.count() - temps_reel_15.count())

# %% [markdown]
# ## Passage du temps réel au pas de 30 minutes

# %%
demi_heure = F.timestamp_seconds(F.floor(F.unix_timestamp("horodatage_utc") / 1800) * 1800)
temps_reel = (
    temps_reel_15.withColumn("horodatage_utc", demi_heure)
    .groupBy("code_region", "region", "horodatage_utc", "source")
    .agg(F.count("*").alias("nb_quarts"), *[F.avg(m).alias(m) for m in MESURES])
)
incompletes = temps_reel.where("nb_quarts < 2").count()
temps_reel = temps_reel.where("nb_quarts = 2").drop("nb_quarts")
print("Demi-heures temps réel incomplètes écartées :", incompletes)

# %% [markdown]
# ## Union et priorité à la donnée définitive

# %%
priorite = Window.partitionBy("code_region", "horodatage_utc").orderBy(F.when(F.col("source") == "definitif", 0).otherwise(1))
unifie = (
    definitif.unionByName(temps_reel)
    .withColumn("rang", F.row_number().over(priorite))
    .where("rang = 1").drop("rang")
    .withColumn("horodatage_paris", F.from_utc_timestamp("horodatage_utc", "Europe/Paris"))
    .withColumn("date_chargement", F.current_timestamp())
)

# %% [markdown]
# ## Écriture incrémentale (MERGE)
# Une donnée définitive remplace toujours une donnée temps réel ; une donnée temps réel révisée remplace l'ancienne valeur temps réel.

# %%
if not spark.catalog.tableExists(CIBLE):
    unifie.write.format("delta").saveAsTable(CIBLE)
    print("Table créée.")
else:
    (DeltaTable.forName(spark, CIBLE).alias("c")
     .merge(unifie.alias("n"), "c.code_region = n.code_region AND c.horodatage_utc = n.horodatage_utc")
     .whenMatchedUpdateAll(condition="n.source = 'definitif' OR c.source = 'temps_reel'")
     .whenNotMatchedInsertAll()
     .execute())
    print("MERGE effectué.")

silver = spark.table(CIBLE)
display(silver.groupBy("source").agg(F.count("*").alias("lignes"), F.min("horodatage_utc").alias("debut"), F.max("horodatage_utc").alias("fin")))

# %% [markdown]
# ## Contrôles qualité
# Une région doit avoir 48 demi-heures par jour (en UTC, il n'y a pas de changement d'heure).

# %%
couverture = (
    silver.withColumn("date_utc", F.to_date("horodatage_utc"))
    .groupBy("date_utc", "code_region", "region")
    .agg(F.count("*").alias("nb_creneaux"), F.first("source").alias("source"))
    .withColumn("attendu", F.lit(48))
)
# Bornes de l'analyse : on écarte la demi-heure du 31/12/2012 (UTC) qui ouvre la série et le jour en cours, forcément partiel.
# Les jours sans aucune donnée n'apparaissent pas dans un groupBy : on les reconstitue avec un calendrier complet.
bornes = silver.agg(F.greatest(F.to_date(F.min("horodatage_utc")), F.lit("2013-01-01").cast("date")).alias("d0"),
                    F.date_sub(F.current_date(), 1).alias("d1")).first()
calendrier = spark.sql(f"SELECT explode(sequence(date'{bornes.d0}', date'{bornes.d1}', interval 1 day)) AS date_utc")
regions = silver.select("code_region", "region").distinct()
couverture = (
    calendrier.crossJoin(regions).join(couverture, ["date_utc", "code_region", "region"], "left")
    .fillna({"nb_creneaux": 0, "attendu": 48, "source": "absent"})
    .where(F.col("date_utc").between(bornes.d0, bornes.d1))
)
couverture.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("qualite_couverture")

maintenant = F.current_timestamp()
controles = spark.createDataFrame([
    ("Doublons région × demi-heure", silver.groupBy("code_region", "horodatage_utc").count().where("count > 1").count()),
    ("Consommations négatives ou nulles", silver.where("consommation <= 0").count()),
    ("Jours incomplets (moins de 48 demi-heures)", couverture.where("nb_creneaux between 1 and 47").count()),
    ("Jours sans aucune donnée (région × jour)", couverture.where("nb_creneaux = 0").count()),
    ("Demi-heures temps réel incomplètes écartées", incompletes),
], ["controle", "valeur"]).withColumn("statut", F.when(F.col("valeur") == 0, "OK").otherwise("À surveiller")).withColumn("horodatage_utc", maintenant)
controles.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("qualite_controles")
display(controles)

# %% [markdown]
# ## Trous de couverture
# Les périodes où une région n'a aucune donnée, regroupées en plages continues.

# %%
trous = couverture.where("nb_creneaux = 0").withColumn(
    "groupe", F.datediff("date_utc", F.lit("2000-01-01")) - F.row_number().over(Window.partitionBy("region").orderBy("date_utc"))
).groupBy("region", "groupe").agg(F.min("date_utc").alias("du"), F.max("date_utc").alias("au"), F.count("*").alias("jours")).drop("groupe")
display(trous.orderBy("region", "du"))

journal = spark.createDataFrame([(silver.count(),)], ["lignes"]).select(
    F.current_timestamp().alias("horodatage_utc"), F.lit("silver").alias("etape"), F.lit(CIBLE).alias("objet"),
    F.col("lignes").cast("long"), F.lit(None).cast("long").alias("octets"))
journal.write.mode("append").format("delta").saveAsTable("journal_chargements")

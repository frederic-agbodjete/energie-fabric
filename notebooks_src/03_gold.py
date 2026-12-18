# %% [markdown]
# # 03 · Modèle en étoile (gold)
#
# Tables prêtes pour Power BI en **Direct Lake** (lues directement dans OneLake, sans import) :
#
# | Table | Grain | Rôle |
# |---|---|---|
# | `fait_energie_heure` | région × heure (heure de Paris) | consommation, production, échanges, en MWh |
# | `fait_production_filiere` | région × jour × filière | mix de production, en MWh |
# | `dim_date` | jour | calendrier, saisons, jours fériés |
# | `dim_region` | région | 12 régions de France métropolitaine (hors Corse) |
# | `dim_filiere` | filière | renouvelable ou non, ordre et couleur d'affichage |
#
# **Conversion des unités** : RTE publie des **puissances moyennes en MW** par demi-heure.
# Une demi-heure à P MW représente P × 0,5 **MWh** d'énergie. Toutes les tables gold sont en MWh.

# %%
import datetime as dt

from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")
silver = spark.table("silver_eco2mix_30min")
FILIERES = ["nucleaire", "hydraulique", "eolien", "solaire", "bioenergies", "thermique"]


def ecrire(df, nom):
    df.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable(nom)
    print(f"{nom} : {spark.table(nom).count():,} lignes")

# %%
base = (
    silver.withColumn("date", F.to_date("horodatage_paris"))
    .withColumn("heure", F.hour("horodatage_paris"))
    .select("code_region", "date", "heure", *[(F.coalesce(F.col(m), F.lit(0.0)) * 0.5).alias(m) for m in FILIERES + ["consommation", "ech_physiques", "pompage"]])
)
fait_heure = (
    base.groupBy("code_region", "date", "heure")
    .agg(
        F.sum("consommation").alias("consommation_mwh"),
        F.sum(sum(F.col(f) for f in FILIERES)).alias("production_mwh"),
        F.sum("ech_physiques").alias("echanges_mwh"),
        F.sum("pompage").alias("pompage_mwh"),
        F.count("*").alias("nb_demi_heures"),
    )
    .withColumn("cle_date", F.date_format("date", "yyyyMMdd").cast("int"))
)
ecrire(fait_heure, "fait_energie_heure")

# %%
fait_filiere = (
    base.groupBy("code_region", "date")
    .agg(*[F.sum(f).alias(f) for f in FILIERES])
    .select("code_region", "date", F.expr("stack({}, {}) as (filiere, mwh)".format(
        len(FILIERES), ", ".join(f"'{f}', {f}" for f in FILIERES))))
    .withColumn("cle_date", F.date_format("date", "yyyyMMdd").cast("int"))
)
ecrire(fait_filiere, "fait_production_filiere")

# %% [markdown]
# ## Dimensions

# %%
regions = silver.groupBy("code_region").agg(F.first("region").alias("region"))
grandes_zones = {
    "Île-de-France": "Nord", "Hauts-de-France": "Nord", "Normandie": "Nord", "Grand Est": "Est",
    "Bourgogne-Franche-Comté": "Est", "Auvergne-Rhône-Alpes": "Sud-Est", "Provence-Alpes-Côte d'Azur": "Sud-Est",
    "Occitanie": "Sud-Ouest", "Nouvelle-Aquitaine": "Sud-Ouest", "Bretagne": "Ouest", "Pays de la Loire": "Ouest",
    "Centre-Val de Loire": "Centre",
}
zone = F.create_map(*[F.lit(x) for kv in grandes_zones.items() for x in kv])
ecrire(regions.withColumn("zone", F.coalesce(zone[F.col("region")], F.lit("Autre"))), "dim_region")

filieres = spark.createDataFrame([
    ("nucleaire", "Nucléaire", False, 1, "#FBBF24"),
    ("hydraulique", "Hydraulique", True, 2, "#38BDF8"),
    ("eolien", "Éolien", True, 3, "#2DD4BF"),
    ("solaire", "Solaire", True, 4, "#F97316"),
    ("bioenergies", "Bioénergies", True, 5, "#84CC16"),
    ("thermique", "Thermique fossile", False, 6, "#94A3B8"),
], ["filiere", "libelle", "renouvelable", "ordre", "couleur"])
ecrire(filieres, "dim_filiere")

# %%
def paques(annee):
    """Dimanche de Pâques (algorithme de Meeus)."""
    a, b, c = annee % 19, annee // 100, annee % 100
    d, e = b // 4, b % 4
    g = (8 * b + 13) // 25
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    mois = (h + l - 7 * m + 114) // 31
    jour = (h + l - 7 * m + 114) % 31 + 1
    return dt.date(annee, mois, jour)


bornes = fait_heure.agg(F.min("date").alias("d0"), F.max("date").alias("d1")).first()
feries = []
for an in range(bornes.d0.year, bornes.d1.year + 1):
    p = paques(an)
    feries += [dt.date(an, 1, 1), p + dt.timedelta(1), dt.date(an, 5, 1), dt.date(an, 5, 8), p + dt.timedelta(39),
               p + dt.timedelta(50), dt.date(an, 7, 14), dt.date(an, 8, 15), dt.date(an, 11, 1), dt.date(an, 11, 11), dt.date(an, 12, 25)]
feries_df = spark.createDataFrame([(d,) for d in feries], ["date"]).withColumn("ferie", F.lit(True))

mois_fr = F.element_at(F.array(*[F.lit(m) for m in ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juil.", "août", "sept.", "oct.", "nov.", "déc."]]), F.month("date"))
jours_fr = F.element_at(F.array(*[F.lit(j) for j in ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]]), F.col("num_jour_semaine"))
dim_date = (
    spark.sql(f"SELECT explode(sequence(date'{bornes.d0}', date'{bornes.d1}', interval 1 day)) AS date")
    .join(feries_df, "date", "left").fillna({"ferie": False})
    .withColumn("cle_date", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("annee", F.year("date"))
    .withColumn("mois", F.month("date"))
    .withColumn("nom_mois", mois_fr)
    .withColumn("annee_mois", F.date_format("date", "yyyy-MM"))
    .withColumn("trimestre", F.concat(F.lit("T"), F.quarter("date")))
    .withColumn("num_jour_semaine", ((F.dayofweek("date") + 5) % 7) + 1)
    .withColumn("jour_semaine", jours_fr)
    .withColumn("type_jour", F.when(F.col("ferie"), "Férié").when(F.col("num_jour_semaine") >= 6, "Week-end").otherwise("Ouvré"))
    .withColumn("saison", F.when(F.col("mois").isin(12, 1, 2), "Hiver").when(F.col("mois").isin(3, 4, 5), "Printemps")
                .when(F.col("mois").isin(6, 7, 8), "Été").otherwise("Automne"))
)
ecrire(dim_date, "dim_date")

# %% [markdown]
# ## Contrôle de cohérence
# La consommation annuelle de la France métropolitaine (hors Corse) doit tourner autour de 430 à 480 TWh.

# %%
display(
    spark.table("fait_energie_heure").join(spark.table("dim_date").select("date", "annee"), "date")
    .groupBy("annee").agg((F.sum("consommation_mwh") / 1e6).alias("consommation_TWh"), (F.sum("production_mwh") / 1e6).alias("production_TWh"))
    .orderBy("annee")
)

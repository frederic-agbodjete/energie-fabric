# %% [markdown]
# # 00 · Orchestration quotidienne
#
# Point d'entrée planifié chaque matin : enchaîne les trois étapes dans l'ordre, avec leurs dépendances.
# `runMultiple` exécute les notebooks dans **la même session Spark** (démarrage unique, plus rapide et moins coûteux
# que trois exécutions séparées). Si une étape échoue, les suivantes ne partent pas et l'exécution planifiée
# apparaît en échec dans le hub de surveillance (alerte par e-mail possible sur la planification).

# %%
dag = {
    "activities": [
        {"name": "bronze", "path": "01_ingestion_bronze", "timeoutPerCellInSeconds": 1800},
        {"name": "silver", "path": "02_silver", "timeoutPerCellInSeconds": 1800, "dependencies": ["bronze"]},
        {"name": "gold", "path": "03_gold", "timeoutPerCellInSeconds": 1800, "dependencies": ["silver"]},
    ],
    "timeoutInSeconds": 7200,
}
resultats = notebookutils.notebook.runMultiple(dag, {"displayDAGViaGraphviz": False})
for nom, r in resultats.items():
    print(nom, "->", "OK" if r["exception"] is None else r["exception"])

# %% [markdown]
# ## Rafraîchissement du modèle Direct Lake
# Direct Lake lit les fichiers Delta sans les copier : le « refresh » ne recharge pas de données,
# il recadre simplement le modèle sur la dernière version des tables (quelques secondes).

# %%
import sempy.fabric as fabric

fabric.refresh_dataset("sm_energie")
print("Modèle sm_energie recadré sur les dernières tables gold.")

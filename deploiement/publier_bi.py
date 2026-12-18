"""Publie le modèle sémantique Direct Lake puis le rapport Power BI dans l'espace de travail Fabric courant.

À lancer depuis un notebook Fabric :
    import requests; exec(requests.get("https://raw.githubusercontent.com/frederic-agbodjete/energie-fabric/main/deploiement/publier_bi.py").text)
Les fichiers TMDL / PBIR sont lus dans le dépôt (powerbi/manifest.json) ; les jetons {{...}} sont remplacés
par les valeurs de l'espace de travail (point de terminaison SQL du Lakehouse, identifiant du modèle).
"""
import base64
import time

import requests
import sempy.fabric as fabric

REF = globals().get("REF_GIT", "main")
DEPOT = f"https://raw.githubusercontent.com/frederic-agbodjete/energie-fabric/{REF}/powerbi"
client = fabric.FabricRestClient()
ws = fabric.get_workspace_id()
nom_ws = client.get(f"/v1/workspaces/{ws}").json()["displayName"]

lh = next(l for l in client.get(f"/v1/workspaces/{ws}/lakehouses").json()["value"] if l["displayName"] == "lh_energie")
sql = client.get(f"/v1/workspaces/{ws}/lakehouses/{lh['id']}").json()["properties"]["sqlEndpointProperties"]
jetons = {"{{SQL_ENDPOINT}}": sql["connectionString"], "{{SQL_ID}}": sql["id"], "{{WS_NAME}}": nom_ws}
manifest = requests.get(f"{DEPOT}/manifest.json", timeout=60).json()


def attendre(r):
    while r.status_code == 202:
        time.sleep(int(r.headers.get("Retry-After", 3)))
        r = client.get(r.headers["Location"])
        if r.status_code == 200 and r.json().get("status") in ("Running", "NotStarted"):
            r.status_code = 202
        elif r.status_code == 200 and r.json().get("status") == "Failed":
            raise RuntimeError(r.json())
    if r.status_code >= 400:
        raise RuntimeError(r.text)
    return r


def publier(dossier, type_api, nom):
    parts = []
    for rel in manifest[dossier]:
        texte = requests.get(f"{DEPOT}/{dossier}/{rel}", timeout=60).text
        for k, v in jetons.items():
            texte = texte.replace(k, v)
        parts.append({"path": rel, "payloadType": "InlineBase64", "payload": base64.b64encode(texte.encode()).decode()})
    existants = {i["displayName"]: i["id"] for i in client.get(f"/v1/workspaces/{ws}/{type_api}").json()["value"]}
    if nom in existants:
        attendre(client.post(f"/v1/workspaces/{ws}/{type_api}/{existants[nom]}/updateDefinition", json={"definition": {"parts": parts}}))
        print(f"{nom} : mis à jour")
    else:
        attendre(client.post(f"/v1/workspaces/{ws}/{type_api}", json={"displayName": nom, "definition": {"parts": parts}}))
        print(f"{nom} : créé")
    return {i["displayName"]: i["id"] for i in client.get(f"/v1/workspaces/{ws}/{type_api}").json()["value"]}[nom]


# Le point de terminaison SQL doit connaître les tables gold avant de cadrer le modèle Direct Lake.
r = client.post(f"/v1/workspaces/{ws}/sqlEndpoints/{sql['id']}/refreshMetadata", json={})
if r.status_code in (200, 202):
    try:
        attendre(r)
    except Exception as e:
        print("Synchronisation SQL :", e)

id_modele = publier("sm_energie.SemanticModel", "semanticModels", "sm_energie")
jetons["{{MODEL_ID}}"] = id_modele
fabric.refresh_dataset("sm_energie", workspace=ws)
time.sleep(20)
id_rapport = publier("Energie.Report", "reports", "Energie - Pilotage électrique régional")

# Vérification : quelques mesures calculées par le modèle.
print(fabric.evaluate_measure("sm_energie", ["Consommation (TWh)", "Production (TWh)", "Taux de couverture", "Pointe horaire (GW)"],
                              ["dim_date[annee]"], workspace=ws).to_string())
print(f"Rapport : https://app.fabric.microsoft.com/groups/{ws}/reports/{id_rapport}")

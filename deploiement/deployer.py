"""Déploie (ou met à jour) les notebooks du dépôt dans l'espace de travail Fabric courant.

À lancer depuis un notebook Fabric :
    import requests; exec(requests.get("https://raw.githubusercontent.com/frederic-agbodjete/energie-fabric/main/deploiement/deployer.py").text)
Utilise l'API REST Fabric (Items - Create / Update Definition) avec l'identité de l'utilisateur du notebook.
"""
import base64
import time

import requests
import sempy.fabric as fabric

DEPOT = f"https://raw.githubusercontent.com/frederic-agbodjete/energie-fabric/{globals().get('REF_GIT', 'main')}/notebooks"
NOTEBOOKS = ["00_orchestration", "01_ingestion_bronze", "02_silver", "03_gold"]

client = fabric.FabricRestClient()
ws = fabric.get_workspace_id()


def attendre(reponse):
    """Les créations sont des opérations longues (202) : on suit l'URL Location jusqu'à la fin."""
    while reponse.status_code == 202:
        time.sleep(int(reponse.headers.get("Retry-After", 3)))
        reponse = client.get(reponse.headers["Location"])
        if reponse.status_code == 200 and reponse.json().get("status") in ("Running", "NotStarted"):
            reponse.status_code = 202
    reponse.raise_for_status()
    return reponse


existants = {i["displayName"]: i["id"] for i in client.get(f"/v1/workspaces/{ws}/notebooks").json()["value"]}
for nom in NOTEBOOKS:
    contenu = requests.get(f"{DEPOT}/{nom}.ipynb", timeout=60).content
    definition = {"format": "ipynb", "parts": [{"path": "notebook-content.ipynb", "payloadType": "InlineBase64",
                                                 "payload": base64.b64encode(contenu).decode()}]}
    if nom in existants:
        r = client.post(f"/v1/workspaces/{ws}/notebooks/{existants[nom]}/updateDefinition", json={"definition": definition})
        action = "mis à jour"
    else:
        r = client.post(f"/v1/workspaces/{ws}/notebooks", json={"displayName": nom, "definition": definition})
        action = "créé"
    attendre(r)
    print(f"{nom} : {action}")

"""Exécute les notebooks du pipeline l'un après l'autre (API Jobs de Fabric) et affiche le statut de chacun.

À lancer depuis un notebook Fabric :
    import requests; exec(requests.get("https://raw.githubusercontent.com/frederic-agbodjete/energie-fabric/main/deploiement/executer.py").text)
Variable optionnelle avant l'appel : A_EXECUTER = ["02_silver", "03_gold"]
"""
import time

import sempy.fabric as fabric

client = fabric.FabricRestClient()
ws = fabric.get_workspace_id()
ordre = globals().get("A_EXECUTER") or ["01_ingestion_bronze", "02_silver", "03_gold"]
ids = {i["displayName"]: i["id"] for i in client.get(f"/v1/workspaces/{ws}/notebooks").json()["value"]}

for nom in ordre:
    debut = time.time()
    r = client.post(f"/v1/workspaces/{ws}/items/{ids[nom]}/jobs/instances?jobType=RunNotebook")
    r.raise_for_status()
    suivi = r.headers["Location"]
    while True:
        time.sleep(15)
        etat = client.get(suivi).json()
        if etat["status"] not in ("NotStarted", "InProgress"):
            break
    print(f"{nom} : {etat['status']} en {(time.time() - debut) / 60:.1f} min")
    if etat["status"] != "Completed":
        print(etat.get("failureReason"))
        break

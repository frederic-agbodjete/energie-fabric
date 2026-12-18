"""Planifie 00_orchestration chaque jour à 06:30 (heure de Paris) via l'API Job Scheduler de Fabric.

À lancer depuis un notebook Fabric :
    import requests; exec(requests.get("https://raw.githubusercontent.com/frederic-agbodjete/energie-fabric/main/deploiement/planifier.py").text)
"""
import datetime as dt

import sempy.fabric as fabric

client = fabric.FabricRestClient()
ws = fabric.get_workspace_id()
nb = next(i for i in client.get(f"/v1/workspaces/{ws}/notebooks").json()["value"] if i["displayName"] == "00_orchestration")
base = f"/v1/workspaces/{ws}/items/{nb['id']}/jobs/RunNotebook/schedules"
for ancien in client.get(base).json().get("value", []):
    client.delete(f"{base}/{ancien['id']}")
debut = dt.datetime.utcnow().replace(microsecond=0)
r = client.post(base, json={"enabled": True, "configuration": {
    "type": "Daily", "times": ["06:30"], "localTimeZoneId": "Romance Standard Time",
    "startDateTime": debut.isoformat(), "endDateTime": (debut + dt.timedelta(days=365)).isoformat()}})
print(r.status_code, r.text[:300])

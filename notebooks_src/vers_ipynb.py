"""Convertit les notebooks source (.py, cellules « # %% ») en .ipynb Fabric rattachés au Lakehouse lh_energie."""
import json, pathlib, re, sys

WS, LH = "998b62ed-940e-45d8-ad2f-cce9f245ff52", "0c8bac95-8dcc-4b94-880e-1efc28b78005"
src, out = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
for f in sorted(src.glob("0*.py")):
    cells = []
    for bloc in re.split(r"^# %%", f.read_text(encoding="utf-8"), flags=re.M)[1:]:
        md = bloc.startswith(" [markdown]")
        lignes = bloc.split("\n", 1)[1].strip("\n").split("\n")
        if md:
            lignes = [re.sub(r"^# ?", "", l) for l in lignes]
        texte = [l + "\n" for l in lignes]
        texte[-1] = texte[-1].rstrip("\n")
        c = {"cell_type": "markdown" if md else "code", "metadata": {}, "source": texte}
        if not md:
            c.update(execution_count=None, outputs=[])
        cells.append(c)
    nb = {"nbformat": 4, "nbformat_minor": 5, "cells": cells, "metadata": {
        "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark"},
        "language_info": {"name": "python"},
        "dependencies": {"lakehouse": {"default_lakehouse": LH, "default_lakehouse_name": "lh_energie",
                                       "default_lakehouse_workspace_id": WS}}}}
    (out / (f.stem + ".ipynb")).write_text(json.dumps(nb, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f.stem, len(cells), "cellules")

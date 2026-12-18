"""Génère le modèle sémantique Direct Lake (TMDL) et le rapport Power BI (PBIR) du projet Énergie.

Sortie : powerbi/sm_energie.SemanticModel et powerbi/Energie.Report, plus powerbi/manifest.json
(liste des fichiers lue par deploiement/publier_bi.py dans Fabric).
Les valeurs propres à l'espace de travail sont des jetons remplacés au déploiement :
{{SQL_ENDPOINT}}, {{SQL_ID}} (point de terminaison SQL du Lakehouse), {{WS_NAME}}, {{MODEL_ID}}.
"""
import json
import os
import pathlib
import uuid

RACINE = pathlib.Path(__file__).resolve().parent.parent / "powerbi"
SM, RP = "sm_energie.SemanticModel", "Energie.Report"


def guid(*parts):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, "energie/" + "/".join(parts)))


# ============================================================== MODÈLE SÉMANTIQUE
# (nom, type TMDL, options) ; options : cache, cle, tri=<colonne>, fmt=<format>, somme
TABLES = {
    "dim_date": [("date", "dateTime", "cle fmt=dd/mm/yyyy"), ("cle_date", "int64", "cache"), ("annee", "int64", "fmt=0"),
                 ("mois", "int64", "cache"), ("nom_mois", "string", "tri=mois"), ("annee_mois", "string", ""),
                 ("trimestre", "string", ""), ("num_jour_semaine", "int64", "cache"),
                 ("jour_semaine", "string", "tri=num_jour_semaine"), ("type_jour", "string", ""),
                 ("saison", "string", ""), ("ferie", "boolean", "")],
    "dim_region": [("code_region", "int64", "cache"), ("region", "string", ""), ("zone", "string", "")],
    "dim_filiere": [("filiere", "string", "cache"), ("libelle", "string", "tri=ordre"), ("renouvelable", "boolean", ""),
                    ("ordre", "int64", "cache"), ("couleur", "string", "cache")],
    "fait_energie_heure": [("code_region", "int64", "cache"), ("date", "dateTime", "cache"), ("heure", "int64", "fmt=0"),
                           ("consommation_mwh", "double", "cache somme"), ("production_mwh", "double", "cache somme"),
                           ("echanges_mwh", "double", "cache somme"), ("pompage_mwh", "double", "cache somme"),
                           ("nb_demi_heures", "int64", "cache somme"), ("cle_date", "int64", "cache")],
    "fait_production_filiere": [("code_region", "int64", "cache"), ("date", "dateTime", "cache"), ("filiere", "string", "cache"),
                                ("mwh", "double", "cache somme"), ("cle_date", "int64", "cache")],
    "qualite_couverture": [("date_utc", "dateTime", "cache"), ("code_region", "int64", "cache"), ("region", "string", "cache"),
                           ("nb_creneaux", "int64", "somme"), ("source", "string", ""), ("attendu", "int64", "cache somme")],
    "qualite_controles": [("controle", "string", ""), ("valeur", "int64", "somme fmt=#,0"), ("statut", "string", ""),
                          ("horodatage_utc", "dateTime", "fmt=dd/mm/yyyy hh:nn")],
    "journal_chargements": [("horodatage_utc", "dateTime", "fmt=dd/mm/yyyy hh:nn"), ("etape", "string", ""),
                            ("objet", "string", ""), ("lignes", "int64", "somme fmt=#,0"), ("octets", "int64", "cache somme")],
}

F, P, Q = "fait_energie_heure", "fait_production_filiere", "qualite_couverture"
MESURES = {
    F: [
        ("Consommation (TWh)", "DIVIDE ( SUM ( fait_energie_heure[consommation_mwh] ), 1000000 )", "#,0.0", "Bilan"),
        ("Production (TWh)", "DIVIDE ( SUM ( fait_energie_heure[production_mwh] ), 1000000 )", "#,0.0", "Bilan"),
        ("Taux de couverture", "DIVIDE ( [Production (TWh)], [Consommation (TWh)] )", "0%", "Bilan"),
        ("Solde des échanges (TWh)", "DIVIDE ( SUM ( fait_energie_heure[echanges_mwh] ), 1000000 )", "+#,0.0;-#,0.0;0", "Échanges"),
        ("Profil régional",
         "VAR s = [Solde des échanges (TWh)]\nRETURN IF ( ISBLANK ( s ), BLANK (), IF ( s > 0, \"Importatrice\", \"Exportatrice\" ) )",
         None, "Échanges"),
        ("Puissance moyenne (GW)",
         "DIVIDE ( SUM ( fait_energie_heure[consommation_mwh] ), SUM ( fait_energie_heure[nb_demi_heures] ) * 0.5 )"
         " * DISTINCTCOUNT ( fait_energie_heure[code_region] ) / 1000", "#,0.0", "Puissance"),
        ("Pointe horaire (GW)",
         "MAXX (\n    SUMMARIZE ( fait_energie_heure, fait_energie_heure[date], fait_energie_heure[heure] ),\n"
         "    CALCULATE ( SUM ( fait_energie_heure[consommation_mwh] ) )\n) / 1000", "#,0.0", "Puissance"),
        ("Consommation N-1 (TWh)", "CALCULATE ( [Consommation (TWh)], SAMEPERIODLASTYEAR ( dim_date[date] ) )", "#,0.0", "Bilan"),
        ("Évolution vs N-1",
         "-- Une année choisie : comparaison à la même période un an plus tôt.\n"
         "-- Aucune année choisie : dernière année complète comparée à la précédente.\n"
         "IF (\n    HASONEVALUE ( dim_date[annee] ),\n"
         "    VAR n1 = [Consommation N-1 (TWh)]\n    RETURN IF ( NOT ISBLANK ( n1 ), DIVIDE ( [Consommation (TWh)] - n1, n1 ) ),\n"
         "    VAR ref = YEAR ( MAX ( fait_energie_heure[date] ) ) - 1\n"
         "    VAR c = CALCULATE ( [Consommation (TWh)], dim_date[annee] = ref )\n"
         "    VAR p = CALCULATE ( [Consommation (TWh)], dim_date[annee] = ref - 1 )\n"
         "    RETURN DIVIDE ( c - p, p )\n)",
         "+0.0%;-0.0%;0.0%", "Bilan"),
        ("Dernière donnée", "MAX ( fait_energie_heure[date] )", "dd/mm/yyyy", "Qualité"),
    ],
    P: [
        ("Production filière (TWh)", "DIVIDE ( SUM ( fait_production_filiere[mwh] ), 1000000 )", "#,0.0", "Mix"),
        ("Part renouvelable",
         "DIVIDE (\n    CALCULATE ( [Production filière (TWh)], dim_filiere[renouvelable] = TRUE () ),\n"
         "    CALCULATE ( [Production filière (TWh)], ALL ( dim_filiere ) )\n)", "0.0%", "Mix"),
        ("Part nucléaire",
         "DIVIDE (\n    CALCULATE ( [Production filière (TWh)], dim_filiere[filiere] = \"nucleaire\" ),\n"
         "    CALCULATE ( [Production filière (TWh)], ALL ( dim_filiere ) )\n)", "0.0%", "Mix"),
        ("Part dans le mix",
         "DIVIDE ( [Production filière (TWh)], CALCULATE ( [Production filière (TWh)], ALL ( dim_filiere ) ) )", "0.0%", "Mix"),
    ],
    Q: [
        ("Complétude", "DIVIDE ( SUM ( qualite_couverture[nb_creneaux] ), SUM ( qualite_couverture[attendu] ) )", "0.0%", "Qualité"),
        ("Jours-région sans donnée",
         "COUNTROWS ( FILTER ( qualite_couverture, qualite_couverture[nb_creneaux] = 0 ) ) + 0", "#,0", "Qualité"),
        ("Jours-région incomplets",
         "COUNTROWS ( FILTER ( qualite_couverture, qualite_couverture[nb_creneaux] > 0 && qualite_couverture[nb_creneaux] < 48 ) ) + 0",
         "#,0", "Qualité"),
        ("Couleur complétude",
         "VAR c = [Complétude]\nRETURN SWITCH ( TRUE (), ISBLANK ( c ), BLANK (), c >= 0.999, \"#2DD4BF\", c >= 0.9, \"#FBBF24\", \"#FB7185\" )",
         None, "Qualité"),
    ],
}

RELATIONS = [(F, "date", "dim_date", "date"), (F, "code_region", "dim_region", "code_region"),
             (P, "date", "dim_date", "date"), (P, "code_region", "dim_region", "code_region"),
             (P, "filiere", "dim_filiere", "filiere"),
             (Q, "date_utc", "dim_date", "date"), (Q, "code_region", "dim_region", "code_region")]


def table_tmdl(nom, colonnes):
    l = [f"table {nom}", f"\tlineageTag: {guid(nom)}"]
    if nom == "dim_date":
        l.append("\tdataCategory: Time")
    l.append("")
    for m, expr, fmt, dossier in MESURES.get(nom, []):
        corps = expr.replace("\n", "\n\t\t\t")
        l.append(f"\tmeasure '{m}' =" + (f"\n\t\t\t{corps}" if "\n" in expr else f" {expr}"))
        if fmt:
            l.append(f"\t\tformatString: {fmt}")
        l += [f"\t\tdisplayFolder: {dossier}", f"\t\tlineageTag: {guid(nom, m)}", ""]
    for c, typ, opts in colonnes:
        o = opts.split()
        l += [f"\tcolumn {c}", f"\t\tdataType: {typ}"]
        if "cle" in o:
            l.append("\t\tisKey")
        if "cache" in o:
            l.append("\t\tisHidden")
        for x in o:
            if x.startswith("fmt="):
                l.append(f"\t\tformatString: {x[4:]}")
            if x.startswith("tri="):
                l.append(f"\t\tsortByColumn: {x[4:]}")
        l += [f"\t\tlineageTag: {guid(nom, c)}", f"\t\tsummarizeBy: {'sum' if 'somme' in o else 'none'}",
              f"\t\tsourceColumn: {c}", "", "\t\tannotation SummarizationSetBy = User", ""]
    l += [f"\tpartition {nom} = entity", "\t\tmode: directLake", "\t\tsource",
          f"\t\t\tentityName: {nom}", "\t\t\tschemaName: dbo", "\t\t\texpressionSource: DatabaseQuery", ""]
    return "\n".join(l)


def modele():
    d = {}
    d["definition.pbism"] = json.dumps({"version": "4.2", "settings": {}}, indent=2)
    d["definition/database.tmdl"] = "database\n\tcompatibilityLevel: 1604\n"
    d["definition/model.tmdl"] = "\n".join(
        ["model Model", "\tculture: fr-FR", "\tdefaultPowerBIDataSourceVersion: powerBI_V3",
         "\tsourceQueryCulture: fr-FR", "\tdataAccessOptions", "\t\tlegacyRedirects", "\t\treturnErrorValuesAsNull", "",
         "annotation __PBI_TimeIntelligenceEnabled = 0", ""] + [f"ref table {t}" for t in TABLES] + [""])
    d["definition/expressions.tmdl"] = (
        "expression DatabaseQuery =\n\t\tlet\n"
        "\t\t\tdatabase = Sql.Database(\"{{SQL_ENDPOINT}}\", \"{{SQL_ID}}\")\n"
        "\t\tin\n\t\t\tdatabase\n"
        f"\tlineageTag: {guid('DatabaseQuery')}\n\n\tannotation PBI_IncludeFutureArtifacts = False\n")
    d["definition/relationships.tmdl"] = "\n".join(
        f"relationship {guid(a, b, c, e)}\n\tfromColumn: {a}.{b}\n\ttoColumn: {c}.{e}\n" for a, b, c, e in RELATIONS)
    for t, cols in TABLES.items():
        d[f"definition/tables/{t}.tmdl"] = table_tmdl(t, cols)
    return d


# ============================================================== RAPPORT
SCH = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/"
V_VC, V_PAGE, V_REPORT = "2.4.0", "2.0.0", "3.0.0"
W, H = 1280, 720
BG, CARD, LINE, TXT, MUTED = "#0B1120", "#131C31", "#25324B", "#E2E8F0", "#94A3B8"
TEAL, VIOLET, CORAL, AMBER, SKY = "#2DD4BF", "#A78BFA", "#FB7185", "#FBBF24", "#38BDF8"


def L(v):
    if isinstance(v, bool):
        return {"expr": {"Literal": {"Value": "true" if v else "false"}}}
    if isinstance(v, (int, float)):
        return {"expr": {"Literal": {"Value": f"{v}D"}}}
    return {"expr": {"Literal": {"Value": "'" + str(v).replace("'", "''") + "'"}}}


def C(hexa):
    return {"solid": {"color": L(hexa)}}


def mes(nom, table=F):
    return {"Measure": {"Expression": {"SourceRef": {"Entity": table}}, "Property": nom}}


def col(table, nom):
    return {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": nom}}


def proj(field, display=None):
    k = "Measure" if "Measure" in field else "Column"
    native = field[k]["Property"]
    p = {"field": field, "queryRef": field[k]["Expression"]["SourceRef"]["Entity"] + "." + native, "nativeQueryRef": native}
    if display:
        p["displayName"] = display
    return p


class Page:
    def __init__(self, name, titre, sous_titre, court):
        self.name, self.titre, self.sous_titre, self.court = name, titre, sous_titre, court
        self.visuals, self.z = [], 0

    def add(self, vtype, x, y, w, h, roles=None, titre=None, objects=None, container=None, sort=None):
        self.z += 1
        visual = {"visualType": vtype}
        if roles:
            visual["query"] = {"queryState": {r: {"projections": [proj(*f) if isinstance(f, tuple) else proj(f) for f in fs]}
                                              for r, fs in roles.items()}}
            if sort:
                visual["query"]["sortDefinition"] = {"sort": [{"field": sort[0], "direction": sort[1]}], "isDefaultSort": True}
        if objects:
            if vtype == "actionButton":
                for cle in ("icon", "text", "fill", "outline"):
                    nouvelles = []
                    for entree in objects.get(cle, []):
                        props = dict(entree["properties"])
                        if "show" in props:
                            nouvelles.append({"properties": {"show": props.pop("show")}})
                        if props:
                            nouvelles.append({"properties": props, "selector": {"id": "default"}})
                    if cle in objects:
                        objects[cle] = nouvelles
            visual["objects"] = objects
        vco = dict(container or {})
        if titre is not None:
            vco.setdefault("title", [{"properties": {"show": L(True), "text": L(titre)}}])
        if vco:
            visual["visualContainerObjects"] = vco
        visual["drillFilterOtherVisuals"] = True
        self.visuals.append({"$schema": f"{SCH}visualContainer/{V_VC}/schema.json",
                             "name": guid(self.name, str(self.z)).replace("-", "")[:20],
                             "position": {"x": x, "y": y, "z": self.z * 100, "width": w, "height": h, "tabOrder": self.z * 100},
                             "visual": visual})

    def entete(self, pages):
        self.add("textbox", 14, 2, 600, 82, objects={"general": [{"properties": {"paragraphs": [
            {"textRuns": [{"value": "ÉLECTRICITÉ RÉGIONALE · DONNÉES RTE éCO2mix · MICROSOFT FABRIC",
                           "textStyle": {"fontFamily": "Segoe UI Semibold", "fontSize": "8pt", "color": TEAL}}]},
            {"textRuns": [{"value": self.titre, "textStyle": {"fontFamily": "Segoe UI Semibold", "fontSize": "18pt", "color": "#F8FAFC"}}]},
            {"textRuns": [{"value": self.sous_titre, "textStyle": {"fontFamily": "Segoe UI", "fontSize": "9pt", "color": MUTED}}]},
        ]}}]}, container={"background": [{"properties": {"show": L(False)}}], "border": [{"properties": {"show": L(False)}}]})
        bw, gap = 104, 6
        x0 = W - 20 - len(pages) * (bw + gap) + gap
        for i, p in enumerate(pages):
            actif = p.name == self.name
            self.add("actionButton", x0 + i * (bw + gap), 22, bw, 34, objects={
                "icon": [{"properties": {"show": L(False)}}],
                "text": [{"properties": {"show": L(True), "text": L(p.court), "fontColor": C(BG if actif else TXT),
                                         "fontSize": L(9), "fontFamily": L("Segoe UI Semibold"),
                                         "verticalAlignment": L("middle"), "horizontalAlignment": L("center")}}],
                "fill": [{"properties": {"show": L(True), "fillColor": C(TEAL if actif else CARD), "transparency": L(0)}}],
                "outline": [{"properties": {"show": L(True), "lineColor": C(TEAL if actif else LINE), "roundEdge": L(10)}}],
            }, container={"visualLink": [{"properties": {"show": L(True), "type": L("PageNavigation"),
                                                          "navigationSection": L(p.name)}}],
                          "background": [{"properties": {"show": L(False)}}], "border": [{"properties": {"show": L(False)}}]})

    def slicers(self, champs, y=84):
        w = (W - 40 - (len(champs) - 1) * 12) / len(champs)
        for i, (f, t, mode) in enumerate(champs):
            self.add("slicer", round(20 + i * (w + 12)), y, round(w), 56, roles={"Values": [f]}, objects={
                "data": [{"properties": {"mode": L(mode)}}],
                "header": [{"properties": {"show": L(True), "text": L(t), "fontColor": C(MUTED), "textSize": L(8)}}],
                "items": [{"properties": {"fontColor": C(TXT), "background": C(CARD), "textSize": L(10)}}]})

    def kpis(self, y, liste, h=92):
        n = len(liste)
        w = (W - 40 - (n - 1) * 12) / n
        couleurs = [TEAL, VIOLET, CORAL, AMBER, SKY, "#F472B6"]
        for i, (champ, libelle) in enumerate(liste):
            self.add("card", round(20 + i * (w + 12)), y, round(w), h, roles={"Values": [(champ, libelle)]},
                     objects={"labels": [{"properties": {"color": C("#F8FAFC"), "fontSize": L(22), "fontFamily": L("Segoe UI Semibold")}}],
                              "categoryLabels": [{"properties": {"show": L(True), "color": C(MUTED), "fontSize": L(9)}}]},
                     container={"title": [{"properties": {"show": L(False)}}],
                                "border": [{"properties": {"show": L(True), "color": C(couleurs[i % 6]), "radius": L(14)}}],
                                "background": [{"properties": {"show": L(True), "color": C(CARD), "transparency": L(0)}}]})

    def page_json(self):
        return {"$schema": f"{SCH}page/{V_PAGE}/schema.json", "name": self.name, "displayName": self.titre,
                "displayOption": "FitToPage", "height": H, "width": W}


def axes(legende=True):
    o = {"valueAxis": [{"properties": {"show": L(True), "showAxisTitle": L(False), "gridlineShow": L(True)}}],
         "categoryAxis": [{"properties": {"show": L(True), "showAxisTitle": L(False), "axisType": L("Categorical")}}]}
    if legende:
        o["legend"] = [{"properties": {"show": L(True), "position": L("Top"), "showTitle": L(False)}}]
    return o


def serie(mesure_ref, couleur):
    """Couleur d'une série : sans sélecteur (graphiques à une seule série) et ciblée sur la mesure (plusieurs séries)."""
    return [{"properties": {"fill": C(couleur)}}, {"properties": {"fill": C(couleur)}, "selector": {"metadata": mesure_ref}}]


def pages():
    P_ = [Page("p1_synthese", "Vue d'ensemble", "Consommation, production et autonomie électrique des régions depuis 2013", "Synthèse"),
          Page("p2_regions", "Régions", "Qui produit plus qu'il ne consomme ? Bilan et échanges par région", "Régions"),
          Page("p3_mix", "Mix de production", "Nucléaire, hydraulique, éolien, solaire : la place des renouvelables", "Mix"),
          Page("p4_profils", "Profils & pointe", "Quand consomme-t-on ? Heures, jours et saisons", "Profils"),
          Page("p5_qualite", "Qualité des données", "Complétude, contrôles et historique des chargements du pipeline", "Qualité")]
    p1, p2, p3, p4, p5 = P_
    for p in P_:
        p.entete(P_)
    annee, region, saison = col("dim_date", "annee"), col("dim_region", "region"), col("dim_date", "saison")
    mois, filiere = col("dim_date", "annee_mois"), col("dim_filiere", "libelle")
    std = [(annee, "Année", "Dropdown"), (region, "Région", "Dropdown"), (col("dim_region", "zone"), "Zone", "Dropdown"),
           (saison, "Saison", "Dropdown")]

    # ---------------------------------------------------------------- 1. Synthèse
    p1.slicers(std)
    p1.kpis(152, [(mes("Consommation (TWh)"), "Consommation (TWh)"), (mes("Production (TWh)"), "Production (TWh)"),
                  (mes("Taux de couverture"), "Taux de couverture"), (mes("Part renouvelable", P), "Part renouvelable"),
                  (mes("Pointe horaire (GW)"), "Pointe horaire (GW)"), (mes("Évolution vs N-1"), "Consommation vs année précédente")])
    p1.add("lineChart", 20, 256, 820, 220, roles={"Category": [mois], "Y": [(mes("Consommation (TWh)"), "Consommation"),
                                                                            (mes("Production (TWh)"), "Production")]},
           titre="Consommation et production mensuelles (TWh)", sort=(mois, "Ascending"),
           objects={**axes(), "dataPoint": serie(f"{F}.Consommation (TWh)", TEAL) + serie(f"{F}.Production (TWh)", AMBER)})
    p1.add("donutChart", 852, 256, 408, 220, roles={"Category": [filiere], "Y": [(mes("Production filière (TWh)", P), "Production")]},
           titre="Mix de production", objects={"legend": [{"properties": {"show": L(True), "position": L("Right"), "showTitle": L(False)}}],
                                               "labels": [{"properties": {"labelStyle": L("Percent of total")}}]})
    p1.add("clusteredBarChart", 20, 488, 620, 220, roles={"Category": [region], "Y": [(mes("Taux de couverture"), "Taux de couverture")]},
           titre="Taux de couverture par région (production / consommation)", sort=(mes("Taux de couverture"), "Descending"),
           objects={**axes(False), "dataPoint": serie(f"{F}.Taux de couverture", VIOLET), "labels": [{"properties": {"show": L(True)}}]})
    p1.add("columnChart", 652, 488, 608, 220, roles={"Category": [annee], "Y": [(mes("Consommation (TWh)"), "Consommation")]},
           titre="Consommation annuelle (TWh)", sort=(annee, "Ascending"),
           objects={**axes(False), "dataPoint": serie(f"{F}.Consommation (TWh)", SKY)})

    # ---------------------------------------------------------------- 2. Régions
    p2.slicers(std[:1] + std[2:])
    p2.add("tableEx", 20, 152, 740, 556, roles={"Values": [
        region, (mes("Consommation (TWh)"), "Consommation (TWh)"), (mes("Production (TWh)"), "Production (TWh)"),
        (mes("Taux de couverture"), "Couverture"), (mes("Solde des échanges (TWh)"), "Échanges (TWh)"),
        (mes("Profil régional"), "Profil"), (mes("Part renouvelable", P), "Renouvelable")]},
        titre="Bilan électrique par région", sort=(mes("Taux de couverture"), "Descending"))
    p2.add("clusteredBarChart", 772, 152, 488, 556, roles={"Category": [region], "Y": [(mes("Solde des échanges (TWh)"), "Solde")]},
           titre="Solde des échanges (TWh) : + importatrice, − exportatrice", sort=(mes("Solde des échanges (TWh)"), "Descending"),
           objects={**axes(False), "dataPoint": serie(f"{F}.Solde des échanges (TWh)", CORAL), "labels": [{"properties": {"show": L(True)}}]})

    # ---------------------------------------------------------------- 3. Mix
    p3.slicers(std)
    p3.kpis(152, [(mes("Production filière (TWh)", P), "Production (TWh)"), (mes("Part renouvelable", P), "Part renouvelable"),
                  (mes("Part nucléaire", P), "Part nucléaire")])
    p3.add("columnChart", 20, 256, 740, 452, roles={"Category": [annee], "Series": [filiere],
                                                    "Y": [(mes("Production filière (TWh)", P), "Production")]},
           titre="Production par filière et par année (TWh)", sort=(annee, "Ascending"), objects=axes())
    p3.add("hundredPercentStackedBarChart", 772, 256, 488, 452, roles={"Category": [region], "Series": [filiere],
                                                                       "Y": [(mes("Production filière (TWh)", P), "Production")]},
           titre="Mix de production par région", objects=axes())

    # ---------------------------------------------------------------- 4. Profils
    p4.slicers(std)
    p4.add("lineChart", 20, 152, 820, 300, roles={"Category": [col(F, "heure")], "Series": [col("dim_date", "type_jour")],
                                                  "Y": [(mes("Puissance moyenne (GW)"), "Puissance moyenne")]},
           titre="Courbe de charge moyenne par heure (GW)", sort=(col(F, "heure"), "Ascending"), objects=axes())
    p4.add("card", 852, 152, 408, 144, roles={"Values": [(mes("Pointe horaire (GW)"), "Pointe horaire (GW)")]},
           container={"title": [{"properties": {"show": L(False)}}]},
           objects={"labels": [{"properties": {"color": C(CORAL), "fontSize": L(28)}}]})
    p4.add("card", 852, 308, 408, 144, roles={"Values": [(mes("Puissance moyenne (GW)"), "Puissance moyenne appelée (GW)")]},
           container={"title": [{"properties": {"show": L(False)}}]},
           objects={"labels": [{"properties": {"color": C(TEAL), "fontSize": L(28)}}]})
    p4.add("columnChart", 20, 464, 620, 244, roles={"Category": [col("dim_date", "nom_mois")],
                                                    "Y": [(mes("Puissance moyenne (GW)"), "Puissance moyenne")]},
           titre="Saisonnalité : puissance moyenne par mois (GW)", sort=(col("dim_date", "nom_mois"), "Ascending"),
           objects={**axes(False), "dataPoint": serie(f"{F}.Puissance moyenne (GW)", SKY)})
    p4.add("columnChart", 652, 464, 608, 244, roles={"Category": [col("dim_date", "jour_semaine")],
                                                     "Y": [(mes("Puissance moyenne (GW)"), "Puissance moyenne")]},
           titre="Puissance moyenne par jour de la semaine (GW)", sort=(col("dim_date", "jour_semaine"), "Ascending"),
           objects={**axes(False), "dataPoint": serie(f"{F}.Puissance moyenne (GW)", VIOLET)})

    # ---------------------------------------------------------------- 5. Qualité
    p5.slicers([(annee, "Année", "Dropdown"), (region, "Région", "Dropdown")])
    p5.kpis(152, [(mes("Complétude", Q), "Complétude des données"), (mes("Jours-région sans donnée", Q), "Jours-région sans donnée"),
                  (mes("Jours-région incomplets", Q), "Jours-région incomplets"), (mes("Dernière donnée"), "Dernière donnée")])
    p5.add("pivotTable", 20, 256, 740, 452, roles={"Rows": [region], "Columns": [annee], "Values": [(mes("Complétude", Q), "Complétude")]},
           titre="Complétude par région et par année (48 demi-heures attendues par jour)",
           objects={"values": [{"properties": {"backColor": {"solid": {"color": {"expr": mes("Couleur complétude", Q)}}},
                                               "fontColorPrimary": C(BG)},
                                "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}],
                                             "metadata": f"{Q}.Complétude"}}]})
    p5.add("tableEx", 772, 256, 488, 214, roles={"Values": [col("qualite_controles", "controle"), (col("qualite_controles", "valeur"), "Valeur"),
                                                            col("qualite_controles", "statut")]},
           titre="Contrôles qualité du dernier chargement")
    p5.add("tableEx", 772, 482, 488, 226, roles={"Values": [(col("journal_chargements", "horodatage_utc"), "Horodatage (UTC)"),
                                                            col("journal_chargements", "etape"), col("journal_chargements", "objet"),
                                                            (col("journal_chargements", "lignes"), "Lignes")]},
           titre="Journal des chargements", sort=(col("journal_chargements", "horodatage_utc"), "Descending"))
    return P_


THEME = {
    "name": "Energie Nocturne",
    "dataColors": [AMBER, SKY, TEAL, "#F97316", "#84CC16", MUTED, VIOLET, CORAL, "#F472B6", "#818CF8"],
    "background": CARD, "foreground": TXT, "tableAccent": TEAL,
    "good": "#34D399", "bad": CORAL, "neutral": AMBER, "maximum": TEAL, "center": AMBER, "minimum": CORAL,
    "textClasses": {"callout": {"fontSize": 22, "fontFace": "Segoe UI Semibold", "color": "#F8FAFC"},
                    "title": {"fontSize": 11, "fontFace": "Segoe UI Semibold", "color": TXT},
                    "header": {"fontSize": 11, "fontFace": "Segoe UI Semibold", "color": TXT},
                    "label": {"fontSize": 9, "fontFace": "Segoe UI", "color": MUTED}},
    "visualStyles": {
        "*": {"*": {
            "background": [{"show": True, "color": {"solid": {"color": CARD}}, "transparency": 0}],
            "border": [{"show": True, "color": {"solid": {"color": LINE}}, "radius": 14}],
            "title": [{"show": True, "fontColor": {"solid": {"color": TXT}}, "fontSize": 11, "fontFamily": "Segoe UI Semibold"}],
            "visualHeader": [{"show": True, "background": {"solid": {"color": CARD}}, "foreground": {"solid": {"color": MUTED}},
                              "border": {"solid": {"color": CARD}}}],
            "padding": [{"top": 8, "bottom": 8, "left": 12, "right": 12}],
            "categoryAxis": [{"labelColor": {"solid": {"color": MUTED}}, "fontSize": 9, "gridlineShow": False}],
            "valueAxis": [{"labelColor": {"solid": {"color": MUTED}}, "fontSize": 9, "gridlineColor": {"solid": {"color": LINE}},
                           "gridlineStyle": "dotted"}],
            "legend": [{"labelColor": {"solid": {"color": "#CBD5E1"}}, "fontSize": 9}],
            "labels": [{"color": {"solid": {"color": TXT}}, "fontSize": 9}],
            "categoryLabels": [{"color": {"solid": {"color": MUTED}}}],
        }},
        "page": {"*": {"background": [{"color": {"solid": {"color": BG}}, "transparency": 0}],
                       "outspace": [{"color": {"solid": {"color": "#060A14"}}, "transparency": 0}]}},
        "tableEx": {"*": {
            "grid": [{"gridHorizontal": True, "gridHorizontalColor": {"solid": {"color": LINE}}, "gridVertical": False,
                      "outlineColor": {"solid": {"color": LINE}}, "rowPadding": 4}],
            "columnHeaders": [{"fontColor": {"solid": {"color": TEAL}}, "backColor": {"solid": {"color": CARD}}, "fontFamily": "Segoe UI Semibold"}],
            "values": [{"fontColorPrimary": {"solid": {"color": "#CBD5E1"}}, "backColorPrimary": {"solid": {"color": CARD}},
                        "fontColorSecondary": {"solid": {"color": "#CBD5E1"}}, "backColorSecondary": {"solid": {"color": "#18233A"}}}],
            "total": [{"fontColor": {"solid": {"color": TXT}}, "backColor": {"solid": {"color": BG}}}]}},
        "pivotTable": {"*": {
            "columnHeaders": [{"fontColor": {"solid": {"color": TEAL}}, "backColor": {"solid": {"color": CARD}}, "fontFamily": "Segoe UI Semibold"}],
            "rowHeaders": [{"fontColor": {"solid": {"color": TEAL}}, "backColor": {"solid": {"color": CARD}}, "fontFamily": "Segoe UI Semibold"}],
            "values": [{"fontColorPrimary": {"solid": {"color": TXT}}, "backColorPrimary": {"solid": {"color": CARD}},
                        "fontColorSecondary": {"solid": {"color": TXT}}, "backColorSecondary": {"solid": {"color": CARD}}}]}},
        "slicer": {"*": {"items": [{"fontColor": {"solid": {"color": TXT}}, "background": {"solid": {"color": CARD}}}],
                         "header": [{"fontColor": {"solid": {"color": MUTED}}}], "title": [{"show": False}]}},
        "card": {"*": {"title": [{"show": False}]}},
        "textbox": {"*": {"background": [{"show": False}], "border": [{"show": False}], "visualHeader": [{"show": False}],
                          "title": [{"show": False}]}},
        "actionButton": {"*": {"background": [{"show": False}], "border": [{"show": False}], "visualHeader": [{"show": False}],
                               "title": [{"show": False}]}},
    },
}


def rapport():
    d, ps = {}, pages()
    j = lambda o: json.dumps(o, ensure_ascii=False, indent=2)
    d["definition.pbir"] = j({"version": "4.0", "datasetReference": {"byConnection": {
        "connectionString": "Data Source=powerbi://api.powerbi.com/v1.0/myorg/{{WS_NAME}};Initial Catalog=sm_energie;"
                            "Integrated Security=ClaimsToken",
        "pbiServiceModelId": None, "pbiModelVirtualServerName": "sobe_wowvirtualserver",
        "pbiModelDatabaseName": "{{MODEL_ID}}", "name": "EntityDataSource", "connectionType": "pbiServiceXmlaStyleLive"}}})
    d["definition/version.json"] = j({"$schema": f"{SCH}versionMetadata/1.0.0/schema.json", "version": "2.0.0"})
    theme = "Energie_Nocturne.json"
    d[f"StaticResources/RegisteredResources/{theme}"] = j(THEME)
    d["definition/report.json"] = j({
        "$schema": f"{SCH}report/{V_REPORT}/schema.json",
        "themeCollection": {"customTheme": {"name": theme, "type": "RegisteredResources",
                                            "reportVersionAtImport": {"visual": V_VC, "page": V_PAGE, "report": V_REPORT}}},
        "resourcePackages": [{"name": "RegisteredResources", "type": "RegisteredResources",
                              "items": [{"name": theme, "path": theme, "type": "CustomTheme"}]}],
        "settings": {"useStylableVisualContainerHeader": True, "defaultDrillFilterOtherVisuals": True,
                     "allowChangeFilterTypes": True, "useEnhancedTooltips": True}})
    d["definition/pages/pages.json"] = j({"$schema": f"{SCH}pagesMetadata/1.0.0/schema.json",
                                          "pageOrder": [p.name for p in ps], "activePageName": ps[0].name})
    for p in ps:
        d[f"definition/pages/{p.name}/page.json"] = j(p.page_json())
        for v in p.visuals:
            d[f"definition/pages/{p.name}/visuals/{v['name']}/visual.json"] = j(v)
    return d


if __name__ == "__main__":
    manifest = {}
    for dossier, fichiers in ((SM, modele()), (RP, rapport())):
        manifest[dossier] = sorted(fichiers)
        for rel, contenu in fichiers.items():
            chemin = RACINE / dossier / rel
            chemin.parent.mkdir(parents=True, exist_ok=True)
            chemin.write_text(contenu, encoding="utf-8", newline="\n")
    (RACINE / "manifest.json").write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    print({k: len(v) for k, v in manifest.items()})

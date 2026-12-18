# Cadrage — Pilotage de l'électricité régionale avec Microsoft Fabric

> Projet portfolio n° 2. Objectif : montrer tout le cycle de vie de la donnée sur une plateforme demandée en entreprise (Microsoft Fabric), avec des **données réelles, publiques et mises à jour chaque jour**.

---

## 1. Le besoin métier

Tu joues le rôle d'un Data Analyst au service d'un acteur de l'énergie (fournisseur, collectivité, gestionnaire de réseau). Le rapport doit répondre à trois questions :

1. **Combien chaque région consomme-t-elle, et quand ?** Pics de la journée, de la semaine, de l'hiver.
2. **D'où vient l'électricité produite dans chaque région ?** Part du nucléaire, de l'éolien, du solaire, de l'hydraulique, et son évolution depuis 2013.
3. **Quelles régions dépendent des autres ?** Une région qui consomme plus qu'elle ne produit importe de l'électricité.

Formule-les dans ton README avant de commencer : c'est ce qui distingue une analyse d'une simple démo d'outil.

---

## 2. Les données (vérifiées le 18/12/2026)

Source : **ODRÉ** (Open Data Réseaux Énergies, RTE), licence ouverte Etalab, sans clé d'API.

| Jeu de données | Contenu | Période | Granularité | Volume |
|---|---|---|---|---|
| `eco2mix-regional-cons-def` | Données **consolidées et définitives** | 01/01/2013 → 31/10/2026 | 30 min, 12 régions | ~2,9 millions de lignes |
| `eco2mix-regional-tr` | Données **temps réel** | depuis le 01/11/2026 | 15 min, 12 régions | ~55 000 lignes, mises à jour en continu |

Points d'accès (API Opendatasoft v2.1) :

```
# Aperçu JSON (10 lignes)
https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-regional-tr/records?limit=10

# Export complet, idéal pour Fabric
https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-regional-cons-def/exports/parquet
https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-regional-tr/exports/parquet
```

Colonnes utiles : `code_insee_region`, `libelle_region`, `date_heure` (UTC), `consommation`, `thermique`, `nucleaire`, `eolien`, `solaire`, `hydraulique`, `pompage`, `bioenergies`, `ech_physiques`, `stockage_batterie`, `destockage_batterie`, et les taux `tco_*` / `tch_*`.

### Les vrais problèmes de qualité à traiter (c'est là que tu montres ton niveau)

| Problème constaté | Ce que tu dois faire |
|---|---|
| Le jeu temps réel contient des **créneaux futurs vides** (toutes les mesures à null) | Les filtrer en silver, et le documenter |
| **Deux granularités** : 30 min (historique) et 15 min (temps réel) | Ramener le temps réel à 30 min (moyenne de 2 quarts d'heure) ou tout agréger à l'heure |
| **Deux sources qui se raccordent** au 01/11/2026 | Union propre, sans doublon ni trou à la jonction ; garder une colonne `source` |
| Dates en **UTC**, et changements d'heure été/hiver | Convertir en heure de Paris pour l'analyse (pic de 19 h, etc.) |
| Valeurs nulles par filière selon les régions (pas de nucléaire en Île-de-France, par exemple) | Distinguer « 0 » de « non mesuré » |
| Une colonne parasite (`column_68`) | La supprimer en silver |
| Les données « temps réel » sont **révisées** ensuite par RTE | Rechargement des N derniers jours à chaque exécution (fenêtre glissante) |

---

## 3. L'architecture cible (Medallion)

```
API ODRÉ (Parquet)
      │  Data Pipeline (Copy) ou Notebook — planifié chaque jour
      ▼
BRONZE  Lakehouse : fichiers bruts, tels que reçus, horodatés
      │  Notebook PySpark : typage, nettoyage, union, déduplication
      ▼
SILVER  Table Delta « mesures_30min » propre et unifiée
      │  Notebook / SQL : agrégats et tables du modèle
      ▼
GOLD    Tables Delta : fait_mesures_heure, dim_region, dim_date, dim_filiere
      │
      ▼
Modèle sémantique en Direct Lake  ──►  Rapport Power BI  ──►  (alertes via Activator, en bonus)
```

---

## 4. Les étapes

Chaque étape a un **livrable** qui finira sur GitHub.

### Étape 0 — Préparer l'environnement (½ journée)
- Activer l'**essai gratuit Microsoft Fabric** (60 jours) depuis app.fabric.microsoft.com. Il faut un compte Microsoft **professionnel ou scolaire** : un compte Gmail ou Outlook personnel ne fonctionne pas.
- Créer un espace de travail `Energie-Fabric` et un Lakehouse `lh_energie`.
- Relier l'espace de travail à **Git** (intégration GitHub ou Azure DevOps de Fabric) dès le départ.
- **Livrable :** capture de l'espace de travail + dépôt GitHub `energie-fabric` créé.

### Étape 1 — Ingestion en bronze (1 journée)
- Charger l'**historique** une seule fois (export Parquet complet de `cons-def`).
- Charger le **temps réel** chaque jour : pipeline avec une activité *Copy data* (source HTTP), ou un Notebook avec `requests`.
- Écrire dans `Files/bronze/eco2mix_tr/date_chargement=AAAA-MM-JJ/`.
- **Livrable :** pipeline planifié + capture de l'historique des exécutions.

### Étape 2 — Nettoyage en silver (2 jours, le cœur du projet)
- Notebook PySpark : sélection et typage des colonnes, suppression des créneaux vides, conversion UTC → Europe/Paris, alignement à 30 min, union historique + temps réel, déduplication sur (`code_insee_region`, `date_heure`).
- Écrire avec **MERGE** dans une table Delta (chargement incrémental, pas un écrasement complet).
- Ajouter des **contrôles qualité** et les afficher : nombre de lignes par jour et par région (attendu : 48 × 12), trous, doublons, valeurs négatives anormales.
- **Livrable :** notebook commenté + tableau des contrôles qualité.

### Étape 3 — Modèle gold (1 journée)
- Schéma en étoile : `fait_mesures` (région, date-heure, filière, MWh) en **format long** (une ligne par filière), `dim_region` (avec la grande zone géographique), `dim_date` (jour, mois, saison, jour ouvré / week-end, jour férié), `dim_filiere` (renouvelable oui/non, couleur).
- **Livrable :** capture du schéma + script SQL ou notebook.

### Étape 4 — Modèle sémantique Direct Lake et DAX (1–2 jours)
Mesures à écrire toi-même :
- Consommation totale (GWh), Production totale, **Taux de couverture** (production / consommation)
- **Part renouvelable** (%), part de chaque filière
- **Pic de consommation** et l'heure du pic
- Consommation **vs même période N-1**
- **Solde importateur / exportateur** par région
- **Livrable :** capture du modèle + 2 ou 3 mesures expliquées dans le README.

### Étape 5 — Rapport Power BI (2 jours)
Pages suggérées :
1. **Vue nationale** : KPI, courbe de consommation, mix de production.
2. **Carte des régions** : taux de couverture, régions importatrices et exportatrices.
3. **Profil horaire** : heatmap heure × jour de la semaine, effet de l'hiver.
4. **Transition énergétique** : évolution de la part renouvelable 2013 → 2026.
5. **Qualité des données** : fraîcheur, lignes chargées, contrôles. Rare dans les portfolios, très apprécié.
- **Livrable :** captures pleine fenêtre + rapport publié dans l'espace de travail.

### Étape 6 — Automatisation et alerte (bonus, ½ journée)
- Planifier le pipeline chaque jour avec une notification d'échec.
- Bonus : une alerte **Activator** quand la consommation d'une région dépasse un seuil.

### Étape 7 — Mise en valeur (1 journée)
- README avec : besoin, schéma d'architecture, choix techniques et **pourquoi**, problèmes de qualité rencontrés et comment tu les as traités, captures, limites.
- Ajout au portfolio et post LinkedIn.

**Durée totale estimée : 8 à 11 jours de travail**, à faire dans les 60 jours de l'essai Fabric.

---

## 5. Ce que le projet prouve à un recruteur

| Étape du cycle de vie | Preuve dans le projet |
|---|---|
| Collecte | Ingestion d'une API publique, historique + incrémental |
| Stockage | Lakehouse, fichiers bruts et tables Delta |
| Préparation | PySpark, gestion des fuseaux horaires et des granularités, MERGE |
| Qualité | Contrôles chiffrés et page dédiée dans le rapport |
| Modélisation | Schéma en étoile, Direct Lake |
| Analyse | DAX, comparaison N-1, indicateurs métier |
| Restitution | Rapport Power BI orienté décision |
| Industrialisation | Planification, Git, alerte |

---

## 6. Préparer l'entretien

Tu dois pouvoir répondre, avec tes propres mots, à :
- Pourquoi une architecture **bronze / silver / gold** plutôt que tout transformer d'un coup ?
- Pourquoi **Direct Lake** plutôt qu'Import ou DirectQuery ?
- Comment gères-tu les **données révisées** par RTE ?
- Comment as-tu raccordé deux sources de **granularités différentes** ?
- Quelle limite a ton analyse ? (Exemple : les échanges physiques ne disent pas d'où vient l'électricité importée.)

---

## 7. Comment je peux t'aider pendant le projet

Fais toi-même les étapes 2 à 5 : c'est ce qu'on te demandera d'expliquer. Je peux :
- relire ton notebook ou tes mesures DAX et te dire ce qui cloche ;
- t'expliquer une notion (MERGE Delta, Direct Lake, fuseaux horaires en Spark) ;
- t'aider à rédiger le README et le post à la fin.

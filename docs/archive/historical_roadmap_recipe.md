# Archived roadmap recipe

> Historical implementation notes retained for project provenance. For current outcomes and metric definitions, see [results](../results.md) and the [Sprint 2 report](../sprint_2_m5.md). For current setup commands, see [rebuild](../REBUILD.md). Do not use this document as the current operations runbook.

La démo à J+1 et le benchmark à 28 jours répondent à deux besoins. La première reste disponible sur ses 100 séries historiques. L’expérience M5 couvre toute la hiérarchie et conserve ses sorties sous `data/experiments/`. Les résultats de chaque exécution restent identifiables par leur périmètre, leurs fichiers source et leur révision.

## Montée en charge

Le runner exécute Bronze, Silver et Gold dans des conteneurs distincts pour chaque périmètre. Il prend les premières lignes du CSV dans l’ordre d’origine. Un contrôle empêche de mélanger deux périmètres dans une même table Bronze. Le runner relève les cardinalités Delta, le temps écoulé, le maximum échantillonné de `docker stats` et la taille des fichiers de sortie. Il ne lance pas de rejeu CDC dans la mesure de charge.

```bash
python3 scripts/scale_m5.py --raw data/raw/m5 --out data/experiments/scale-100-1000 --series 100 1000
```

Le contrôle complémentaire `scripts/scale_coverage.py` utilise pandas et PyArrow pour observer les catégories, magasins, dates, clés métier et prix manquants dans les tables de recette. Il s’exécute dans l’image Spark existante. Le script exige que chaque table Silver de charge provienne d’une transaction initiale unique.

## Benchmark à 28 jours

Le fichier ZIP d’origine peut être placé dans `data/experiments/input/m5.zip`. Le DAG `smartstock_m5_benchmark` l’exploite en lecture seule et publie les résultats dans un répertoire dédié. Il vérifie que le fichier d’évaluation et le fichier de validation contiennent le même historique sur les jours 1 à 1 913. La troisième fenêtre, des jours 1 914 à 1 941, est la validation publique de M5.

Le benchmark utilise cinq candidats. Les deux références répètent les 7 ou 28 dernières observations. Les modèles globaux sont une régression linéaire régularisée, une forêt et un gradient boosting. Ils apprennent sur des jours et séries échantillonnés de façon reproductible jusqu’à la date de coupure. Dans chaque prévision récursive, les observations de demande s’arrêtent à la coupure. Les variables futures se limitent aux informations M5 de calendrier et de prix disponibles pour la date visée. Les absences de prix et de variation portent chacune un indicateur explicite.

Le score agrège les prévisions par le bas sur les douze niveaux et vérifie la cohérence des totaux. Le RMSSE écarte les zéros de début d’historique pour construire son dénominateur. Le poids de chaque série est proportionnel à la valeur de ses ventes sur les 28 jours précédant la coupure. Chaque niveau contribue avec le même poids au WRMSSE final. Le rapport détaille les erreurs par origine, niveau et modèle. [Article de référence sur M5](https://www.sciencedirect.com/science/article/pii/S0169207021001874)

Le modèle final est choisi sur la moyenne des trois dates de coupure. Après refit jusqu’au jour 1 941, le fichier `forecast_d1942_d1969.csv.gz` contient 30 490 lignes à 28 prévisions. Les étiquettes de ces 28 jours ne figurent pas dans le ZIP partagé. Le dossier contient aussi les scores individuels `rmsse_by_series.csv.gz`. Le DAG journalise le rapport, la règle ou l’artefact du modèle et les prévisions dans MLflow.

Le [rapport de clôture du Sprint 2](../sprint_2_m5.md) présente la dernière exécution, la couverture des prix par magasin et date, les résultats détaillés et la soumission de 60 980 lignes vérifiée contre le gabarit M5.

## Orchestration et contrôle bloquant

`smartstock_finite_pipeline` comporte onze tâches. La VM de recette active aussi la douzième tâche de publication Superset avant le rapport final. Chaque étape de traitement journalise ses entrées, les versions et compteurs Delta avant et après écriture, le numéro de tentative et la durée. Les audits Bronze et Silver contrôlent la couverture et l’unicité. Le manifeste final contient aussi l’empreinte des fichiers, le périmètre, la révision, la date limite d’entraînement, le score de test, le run MLflow et la date de prévision.

Le second DAG `smartstock_m5_benchmark` lance l’expérience 28 jours et enregistre ses artefacts. Il est indépendant de la publication quotidienne. Le consommateur Spark Streaming reste un service séparé.

Pour le test bloquant, déclencher le premier DAG avec la configuration `{"max_invalid_rows":0}` après avoir placé la ligne synthétique en Bronze. Le contrôle écrit le rapport d’échec et la quarantaine, puis bloque Silver, Gold et la publication des prévisions. Vérifier que les empreintes de la prévision et du rapport métier publiés avant le test restent identiques.

## CDC et préservation des données

Le script de recette `scripts/verify_cdc_correction.py` écrit sur l’instance de test dédiée. Il vérifie dans Delta qu’une correction apparaît une fois, puis remet la valeur de départ et vérifie son arrivée à son tour. La couche Silver privilégie l’historique enrichi pour les événements M5 apparus dans les deux sources. Le rejeu répété conserve le nombre de clés uniques.

Debezium émet un événement de suppression avec une image `before` et un champ `after` nul. Le connecteur désactive les tombstones Kafka avec `tombstones.on.delete=false`. Le consommateur de ce projet traite les changements à image `after`, donc une suppression PostgreSQL ne retire aucune ligne de Bronze ou Silver. Ce comportement préserve les preuves de recette et doit être reconsidéré pour un projet qui réplique des suppressions métier.

## Scénario de réapprovisionnement

`smartstock/gold/replenishment.py` construit la table `gold.replenishment_scenarios`. Les options `--lead-days`, `--target-days`, `--on-hand` et `--on-order` permettent de comparer des hypothèses. Le stock cible couvre la demande estimée pendant le délai plus la couverture souhaitée après livraison. La commande suggérée déduit le stock en main et en commande. Une deuxième mesure signale la pénurie potentielle avant livraison.

Le scénario est marqué `simulated_what_if` dans Delta et dans la vue de restitution. Aucun mouvement de stock opérationnel n’en découle.

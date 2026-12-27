# Journal de contribution - SmartStock AI

Ce journal décrit la contribution à la finalisation de SmartStock AI, les vérifications effectuées et leurs résultats. Le périmètre de référence est la démonstration existante sur 100 couples produit–magasin du magasin CA_1.

## Point de départ

Le cahier des charges décrit un pipeline Lambda et médaillon, une prévision de la demande à J+1, un tableau de bord métier et un dispositif de supervision. Les exigences de recette viennent du cahier des charges. La feuille de route du groupe propose aussi des extensions, dont un essai sur 1 000 séries et une évaluation de type compétition M5.

Les chiffres suivants figurent dans le README et le plan existants. Ils correspondent à une exécution antérieure.

| Vérification antérieure | Résultat documenté |
| --- | --- |
| Historique M5 et réconciliation | 191 300 observations et 191 300 lignes valides dans Silver |
| Capture CDC | 21 événements de rejeu contrôlé |
| Quarantaine | 1 ligne de test avec quantité négative |
| Préparation des variables | 188 500 lignes avec historique complet |
| Évaluation sur les 28 dernières dates labellisées | MAE de 1,336 pour la référence J−7, 1,139 pour la régression linéaire et 1,143 pour la forêt aléatoire |
| Orchestration et supervision | DAG Airflow à quatre tâches, dashboard métier FastAPI, dashboard Grafana et six sondes de disponibilité |

La régression linéaire réduit le MAE d’environ 14,7 % sur cet échantillon. Les événements CDC sont rejoués depuis l’historique M5 et les niveaux de stock sont simulés.

# TODO
## Travaux de finalisation

1. Reproduire la démo à partir d’un checkout et d’une configuration propres. Vérifier les sorties Delta, le parcours d’une vente rejouée, la quarantaine et l’absence de double comptage après relance.
2. Vérifier le cube et les chiffres d’affaires à partir des données sources. Contrôler les clés produit, magasin et date ainsi que le traitement des prix manquants.
3. Rendre explicites les périodes d’entraînement, de validation et de test. Comparer J−7, la régression linéaire et la forêt aléatoire sur les mêmes dates avec le MAE et le RMSE. Consigner les résultats et les paramètres dans MLflow.
4. Vérifier la publication des prévisions à J+1 et tracer le calcul d’une alerte sur stock simulé avec ses valeurs d’entrée et son seuil.
5. Vérifier les tâches finies, les relances et l’échec contrôlé dans Airflow. Garder le consommateur streaming dans un service indépendant.
6. Couvrir les quatre vues métier du cahier des charges dans Superset. Ajouter les métriques et alertes techniques manquantes dans Prometheus et Grafana. Vérifier le catalogue et les mesures de gouvernance, de sécurité et de protection des données.
7. Répéter la démonstration et rassembler le dépôt, le rapport technique, la présentation, les preuves et la fiche de contribution.
# TODO

## Journal des vérifications

| Vérification | État | Preuve |
| --- | --- | --- |
| Lecture du cahier des charges et de la feuille de route | Effectuée | Critères et travaux recensés dans ce fichier |
| Relevé de la version existante | Effectué | README, plan et arborescence lus dans VS Code Remote |
| Connexion indépendante au serveur | Vérifiée | Accès SSH à la VM avec la clé publique dédiée |
| Recette et résultats de finalisation | Exécutés | Instance de recette isolée; pièces de preuve conservées dans `livrables/preuves/` |

## Réalisation et résultats

À cette étape historique, le code source et l’instance de recette étaient dans des checkouts distincts. Le dépôt unifié `smartstock-ai-release` est désormais le checkout de référence; les chemins et la procédure actuelle figurent dans [operations](OPERATIONS.md) et [rebuild](REBUILD.md).

| Exigence | Modification ou preuve |
| --- | --- |
| Bronze batch et capture CDC | Chargement des CSV depuis un dossier de recette neuf. Rejeu de 20 ventes M5 et d’une ligne synthétique via PostgreSQL, Debezium, Kafka et Spark. Second rejeu sur les mêmes clés. |
| Qualité et réconciliation | Great Expectations et contrôles des références et des prix. 191 300 clés Silver uniques et une ligne rejetée, y compris après le second rejeu. |
| Cube métier | Cube Spark SQL par date, magasin et catégorie. Dimension catégorie, faits produit et indicateur d’unités sans prix. Total du cube vérifié à 202 130 unités. |
| Prévision | Découpage par date cible en entraînement, validation et test. Comparaison J−7, régression linéaire et forêt aléatoire. 8 400 prédictions sur le test et 100 prévisions à J+1. |
| Stock | Scénario indépendant de la demande prévue, fondé sur la moyenne observée et un nombre déterministe de jours de stock. 31 risques élevés, 32 moyens, 37 faibles. |
| Airflow | Six tâches, de la vérification des sources à l’audit final, avec retries et timeout. Run `marwa_recette_20261212` terminé avec succès. |
| Superset | Quatre jeux de données interrogés avec succès. Dashboard métier avec vues ventes, produits, comparaison des prévisions et stocks simulés, un indicateur de CA et le graphique des risques. Publication depuis Gold vers PostgreSQL par transaction. |
| Grafana et Prometheus | Sondes de disponibilité, mesures de rejet et de durée, débit et retard Kafka. Deux règles de supervision validées par `promtool`. |
| Gouvernance | OpenMetadata 1.12.6 actif. Quatorze tables et treize liens de traçabilité publiés. Interfaces accessibles via la boucle locale et le tunnel SSH. |
| Livrables | Dépôt Git, procédure de recette, rapport technique de 15 pages, présentation de 13 diapositives, fiche Marwa et preuves de recette. |

### Évaluation de la demande à J+1

| Modèle | MAE validation | MAE test | RMSE test | WAPE test |
| --- | ---: | ---: | ---: | ---: |
| Référence saisonnière J−7 | 1,339 | 1,435 | 3,777 | 115,9 % |
| Régression linéaire | 1,093 | 1,139 | 2,627 | 92,0 % |
| Forêt aléatoire | 1,085 | 1,145 | 2,660 | 92,5 % |

La forêt a été retenue selon le MAE de validation. Son MAE de test baisse d’environ 20,2 % par rapport à J−7. La régression linéaire obtient un MAE de test légèrement inférieur sur cette fenêtre. Le benchmark de l’équipe et la recette actuelle utilisent des protocoles différents. La recette actuelle aligne la référence sur la date cible et isole la fenêtre de validation.

| Période des dates cibles | Bornes | Lignes |
| --- | --- | ---: |
| Entraînement | 27 février 2011 au 28 février 2016 | 182 800 |
| Validation | 29 février au 27 mars 2016 | 2 800 |
| Test | 28 mars au 24 avril 2016 | 2 800 |

### Cas de stock simulé

Le 25 avril 2016, le produit HOBBIES_1_019 au magasin CA_1 a un stock simulé de 20 unités et une demande prévue de 9,56 unités. La couverture calculée de 2,09 jours déclenche un risque élevé avec un seuil de 3 jours. Un exemple de lecture métier et la séquence de soutenance sont dans [le parcours de démonstration](demo_walkthrough.md).

### Périmètre de la vérification

La recette à J+1 couvre les 100 séries CA_1 et les dates listées ci-dessus. La quarantaine délibérée produit une règle de qualité en échec tout en laissant les lignes valides rejoindre Silver tant que le seuil de publication le permet. Les expériences complémentaires sont consignées ci-dessous.

### Livrables

- [Rapport technique](../livrables/Rapport_technique_SmartStock_AI.docx)
- [Présentation de soutenance](../livrables/Soutenance.md)
- [Procédure de reproduction indépendante](CLEAN_REPRODUCTION.md)
- [Manifeste d’audit](../livrables/preuves/pipeline_audit_latest.json) et [résultats ML](../livrables/preuves/forecast_metrics_latest.json)

## Recette des quatre sprints de la feuille de route

### Montée en charge

| Périmètre | Lignes dans chacune des couches Bronze, Silver et Gold | Temps total | Pic mémoire échantillonné | Sortie sur disque |
| --- | ---: | ---: | ---: | ---: |
| 100 séries historiques | 191 300 | 108,43 s | 3,16 Gio | 28,05 Mio |
| 1 000 séries | 1 913 000 | 137,04 s | 4,44 Gio | 273,70 Mio |

Les deux périmètres couvrent 1 913 dates et n’ont aucun doublon de clé métier dans Silver. Le test à 1 000 séries couvre HOBBIES et HOUSEHOLD à CA_1, avec 20,52 % de prix manquants. Le traitement Spark des 30 490 séries n’a pas été lancé sur cette VM, le pic de l’essai à 1 000 séries approchant le plafond de 4,5 Gio par conteneur. Le benchmark ci-dessous exploite les 30 490 séries par un parcours indépendant. [Mesures](../livrables/preuves/roadmap/scale_report.json) et [couverture](../livrables/preuves/roadmap/coverage_report.json).

### Benchmark M5 à 28 jours

| Modèle | WRMSSE moyen, 3 fenêtres | WRMSSE de la fenêtre publique d_1914–d_1941 |
| --- | ---: | ---: |
| Référence J−28 | 0,8542 | 0,8377 |
| Régression linéaire régularisée | 0,8782 | 0,7871 |
| Référence J−7 | 0,8938 | 0,8697 |
| Gradient boosting | 0,9345 | 0,8240 |
| Forêt aléatoire | 0,9552 | 0,8311 |

Les coupures d_1857, d_1885 et d_1913 donnent trois fenêtres de 28 jours. Le calcul couvre les douze niveaux de hiérarchie, soit 42 840 agrégats. Le choix moyen retient la référence J−28. Après refit jusqu’à d_1941, les 30 490 séries ont chacune reçu 28 prévisions de d_1942 à d_1969. Les ventes réelles de ces derniers jours ne figurent pas dans l’archive. Le DAG du benchmark s’est exécuté avec succès et a enregistré le résultat dans MLflow, run `e8e9589e61944d71b798a8dab1483c19`. [Scores par niveau](../livrables/preuves/roadmap/benchmark_m5.json), [RMSSE par série](../livrables/preuves/roadmap/rmsse_by_series.csv.gz) et [prévisions](../livrables/preuves/roadmap/forecast_d1942_d1969.csv.gz).

### Airflow, CDC et gouvernance

Le DAG quotidien comporte désormais dix tâches distinctes, du contrôle des sources à l’audit de publication. La recette stricte `marwa_roadmap_gate` a refusé la ligne de test et a bloqué la publication. Les empreintes du rapport de prévision et du rapport métier sont restées identiques. La sélection initiale d’un lot par ordre alphabétique a temporairement ajouté 100 autres séries à Bronze dans l’instance de recette. L’ordre d’origine du CSV est rétabli dans le code, la modification du périmètre d’une table existante est bloquée, et l’état Bronze à 191 300 ventes a été restauré en conservant son historique Delta. [Tâches de la recette stricte](../livrables/preuves/roadmap/roadmap-gate-tasks.json).

Le run `marwa_roadmap_full` a ensuite terminé ses dix tâches avec succès sur les 100 séries d’origine. Il a confirmé 191 300 clés Silver uniques et 100 prévisions à J+1. Les métriques à J+1 sont exactement identiques à celles de la première recette. Le nouveau manifeste associe empreintes des sources et du code, révision Git, périmètre, date cible, métriques et référence du modèle MLflow. Le streaming a repris. [Tâches de la recette complète](../livrables/preuves/roadmap/roadmap-full-tasks.json) et [manifeste](../livrables/preuves/roadmap/pipeline_audit_latest.json).

Une correction PostgreSQL a fait passer la quantité de HOBBIES_1_001 de 0 à 7 dans Bronze, puis la valeur 0 a été restaurée et observée. Une seule ligne Bronze est restée active pour cet événement. Le runbook documente la configuration des tombstones et le traitement des suppressions. [Preuve CDC](../livrables/preuves/roadmap/cdc_correction_latest.json).

Le scénario de stock paramétrable a été testé sur 100 séries avec un délai de quatre jours, une couverture cible de neuf jours, douze unités en main et trois en commande. Il a produit 742 unités suggérées et dix manques avant l’arrivée. Les résultats portent le marqueur `simulated_what_if`. [Preuve du scénario](../livrables/preuves/roadmap/replenishment_latest.json).

Les nouveaux champs de stock ont été vérifiés dans Superset. OpenMetadata référence désormais 15 tables et 14 liens de traçabilité. Le rapport de soutenance comporte 17 pages et la présentation 15 diapositives.

La [procédure de reconstruction](REBUILD.md) détaille les commandes; le [rapport du Sprint 2](sprint_2_m5.md) décrit le protocole du benchmark.

## Interface interactive de réapprovisionnement

La page `/inventory` est reliée à la vue d’ensemble FastAPI. Elle classe les ruptures par urgence, permet de filtrer les 100 références par produit, magasin ou risque et affiche les **56 derniers jours de ventes** du produit sélectionné avec sa prévision à J+1.

Le formulaire recalcule les jours de couverture, le manque avant livraison et la quantité à commander lorsque le stock en main, la quantité déjà commandée, le délai ou la couverture cible évoluent. L’export CSV comprend les paramètres du scénario et les quantités calculées. Il porte sur les lignes sélectionnées ou sur les résultats du filtre lorsqu’aucune ligne n’est cochée. Les ajustements restent dans la session du navigateur. Les données de la VM et les commandes réelles ne sont pas modifiées par la simulation.

Sur le produit HOBBIES_1_019, avec 20 unités en main, 0 déjà commandée et une cible de 7 jours après livraison, un délai de 2 jours donne une commande suggérée de **67 unités** et aucun manque avant livraison. À 5 jours, la commande suggérée atteint **95 unités** et le manque atteint **28 unités**.

La tâche Airflow de réapprovisionnement publie également l’instantané qui alimente cette page. Pour la démo, l’[interface interactive hors ligne](../livrables/Interface_SmartStock_AI.html) contient les données observées sur la VM et conserve les calculs, filtres et exports. La [recette navigateur](../livrables/preuves/interface_recette.json) couvre les 100 références, l’historique, le scénario, l’export sélectionné et l’affichage mobile.

## Clôture du Sprint 2

Le benchmark M5 a été réexécuté sur **30 490 séries** après l’ajout des variations historiques de prix et d’un indicateur de baisse de prix. Le run Airflow `marwa_sprint2_final` a terminé les deux tâches et enregistré les résultats dans MLflow (`a6ef1359a0254d83a5b0e3dc2715d1cb`).

La référence J−28 conserve le meilleur WRMSSE moyen (**0,854199**). La forêt aléatoire obtient **0,780277** sur la fenêtre publique d_1914–d_1941, le meilleur score de cette exécution pour cette fenêtre. Le fichier de soumission contient **60 980 lignes**, dans l’ordre exact du gabarit officiel. Nous avons vérifié **642 600 lignes RMSSE**, les totaux de chaque niveau et la couverture des prix par date et magasin.

Consulter le [rapport du Sprint 2](sprint_2_m5.md) et la [preuve de vérification](../livrables/preuves/sprint2/sprint2_verification.json).


## Clôture du Sprint 3

Le DAG Airflow quotidien enregistre les entrées, les sorties et les volumes Delta à chaque étape. Le run `marwa_sprint3_final` a terminé ses **12 tâches**, publié les 11 preuves d’étape, validé **191 300 ventes Silver** et produit **100 prévisions**. La publication BI a vérifié quatre vues avec le compte lecteur Superset.

Le contrôle strict a rejeté une ligne invalide et bloqué huit tâches en aval. Les empreintes des quatre rapports déjà publiés sont restées identiques. Le [rapport du Sprint 3](sprint_3_airflow.md) décrit le flux et la procédure de recette.

## Clôture du Sprint 4

Le streaming a repris à partir de son checkpoint. Le rejeu de 20 événements a conservé **21 lignes Bronze**. La correction testée sur HOBBIES_1_001 a été observée dans Delta, puis la quantité initiale a été rétablie. L’alerte Prometheus est passée de `pending` à `firing`, puis à `inactive` après le run réussi. Le tableau de bord Grafana et ses indicateurs ont été vérifiés.

Le scénario de réapprovisionnement a été testé dans le navigateur, de la sélection du produit à l’export CSV. Pour HOBBIES_1_019, passer de 2 à 5 jours de délai porte la commande suggérée de **67 à 95 unités**, avec **28 unités** manquantes avant la livraison. La traçabilité a été vérifiée jusqu’à l’artefact MLflow et à la table de scénarios du catalogue OpenMetadata. Les preuves et les résultats sont regroupés dans le [rapport du Sprint 4](sprint_4_demo.md).

## Clôture du Sprint 5

 Ajouté au tableau de bord un classement des ruptures avec leur motif, un comparateur A/B et un brouillon de commande par magasin. La comparaison affiche côte à côte les scénarios à 2 et 5 jours, avec des suggestions de **67 et 95 unités** pour HOBBIES_1_019. Le brouillon permet d’ajuster la quantité retenue avant l’export CSV. La recette navigateur vérifie, par exemple, l’export d’une suggestion de **67 unités** avec une quantité retenue de **71**.

Le [rapport du Sprint 5](sprint_5_reapprovisionnement.md) détaille le parcours de démo et renvoie à la preuve de test.

## Vérification finale et rendu enseignant

La recette finale du 13 décembre 2026 a vérifié la configuration Docker Compose et les réponses HTTP de FastAPI, Airflow, Superset, Grafana, Prometheus, MLflow et OpenMetadata. Les deux tests navigateur sont passés sur la VM. Le parcours du Sprint 5 est également passé sur la version HTML autonome.

La vérification M5 a relu **60 980 lignes de soumission**, **642 600 lignes RMSSE**, **180 lignes de résultats par niveau et fenêtre** et **1 120 lignes de couverture des prix**. Les preuves Airflow ont confirmé **12 tâches réussies**, **11 relevés d’étape**, **huit tâches bloquées** lors de l’essai strict et les **quatre empreintes de publication** intactes après le rejet.

Le [dossier de rendu](../livrables/Rendu_enseignant.md) rassemble le rapport technique, le support de soutenance, la fiche de contribution, la démo hors ligne et les procédures de reproduction. Le code et les preuves couvrent les cinq sprints. Le parcours complet sur la VM reste mesuré sur 100 séries, la montée Spark sur 1 000 séries et le benchmark indépendant sur les 30 490 séries M5.


## Independent GitHub reproduction, 20 December 2026

All seven verification checks were completed in an isolated checkout. See [the clean reproduction procedure](CLEAN_REPRODUCTION.md) and [the dated evidence](../livrables/preuves/clean-reproduction-20261220/).

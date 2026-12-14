# Fiche de contribution individuelle

**Membre** — Marwa
**Projet** — SmartStock AI
**Recette** — 12 décembre 2026

## Travaux réalisés avec l’assistance de Codex

- Revue du cahier des charges et du code existant. Préparation d’une instance de recette distincte pour préserver la démonstration du groupe.
- Consolidation des contrôles Silver et des événements rejoués. Ajout du cube Spark SQL, de la dimension catégorie et d’un audit comparant Silver, Gold et les prévisions.
- Évaluation par date cible, avec des périodes distinctes d’entraînement, de validation et de test. Mise à jour du scénario de couverture de stock et de la traçabilité MLflow.
- Ajout de la restitution Superset et du catalogue OpenMetadata. Mise à jour d’Airflow et de la supervision Prometheus–Grafana.
- Rédaction du journal de contribution, du runbook, du rapport et des diapositives de soutenance.

## Résultats

- 191 300 ventes uniques et 202 130 unités consolidées sur 100 couples produit–magasin.
- Une ligne synthétique isolée, y compris après le second rejeu des mêmes clés.
- 100 prévisions finales et quatre vues métier Superset vérifiées. Le modèle retenu sur la validation atteint un MAE de 1,145 sur le test.
- Six tâches Airflow exécutées avec succès. OpenMetadata référence 14 tables et 13 liens de traçabilité.

Le pipeline de base avait été commencé par l’équipe. Cette fiche décrit les travaux de finalisation auxquels Marwa a contribué. Les preuves figurent dans le [journal de contribution](../docs/contribution_log.md) et dans le dossier `preuves/`.

## Suite de la feuille de route

- Mesure Spark sur 100 et 1 000 séries avec débits de traitement, mémoire, stockage et contrôles de couverture.
- Benchmark récursif à 28 jours sur trois dates de coupure, douze niveaux et 30 490 séries. Résultats WRMSSE, RMSSE par série et prévisions finales enregistrés dans MLflow.
- Ajout des audits Bronze et Silver, validation du contrôle bloquant dans Airflow, preuve de correction CDC et publication d’un scénario de réapprovisionnement paramétrable.

## Interface de décision de stock

- Ajout d’une liste d’alertes filtrable, d’une fiche produit et d’un simulateur de réapprovisionnement interactif.
- Export CSV des références filtrées ou cochées, avec reprise des hypothèses du scénario en cours.
- Test sur les données de la VM, vérification sur écran mobile et mise à disposition d’une version HTML autonome pour la soutenance.

## Clôture des sprints 3 à 5

- **Sprint 3.** Ajout des preuves par étape Airflow, du manifeste et du rapport métier. Validation des 12 tâches, des 100 prévisions et des quatre vues Superset. Le test de rejet a bloqué huit tâches et conservé les quatre rapports précédents.
- **Sprint 4.** Vérification de la reprise CDC, du rejeu sans doublon et d’une correction suivie d’une restauration. Ajout et test de l’alerte Prometheus. Vérification de la traçabilité dans MLflow et OpenMetadata, qui référence 15 tables.
- **Sprint 5.** Ajout des motifs de priorité, de la comparaison A/B et du brouillon de commande éditable. Vérification navigateur et export isolé par magasin, avec une copie HTML hors ligne.

Les résultats des 12 et 13 décembre 2026 et leurs preuves figurent dans le [journal de contribution](../docs/contribution_log.md).

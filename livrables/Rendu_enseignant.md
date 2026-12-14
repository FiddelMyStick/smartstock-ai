# SmartStock AI · Dossier de rendu

SmartStock AI transforme l’historique de ventes M5 en prévisions de demande et en scénarios de réapprovisionnement. Le projet réunit un traitement batch, un flux de changements rejoué depuis PostgreSQL et un Lakehouse Delta.

## Documents et démo

- [Rapport technique PDF](Rapport_technique_SmartStock_AI.pdf) et [version Word](Rapport_technique_SmartStock_AI.docx)
- [Présentation PowerPoint](Soutenance_SmartStock_AI.pptx) et [déroulé de la démonstration](Soutenance.md)
- [Tableau de bord hors ligne](Interface_SmartStock_AI_Sprint_5.html). Ouvrir le fichier HTML dans un navigateur pour tester la comparaison A/B et exporter un brouillon.
- [Fiche de contribution individuelle](contribution_statement.md) et [journal détaillé des cinq sprints](../docs/contribution_log.md)
- [README et démarrage](../README.md), [procédure de reconstruction](../docs/REBUILD.md) et [parcours de démonstration](../docs/demo_walkthrough.md)

## Résultats

| Périmètre | Vérification |
| --- | --- |
| Démonstration intégrée | 100 séries, 191 300 ventes Silver, 100 prévisions à J+1 et quatre vues Superset |
| Montée en charge Spark | 1 000 séries et 1 913 000 ventes, avec réconciliation Bronze, Silver et Gold |
| Benchmark M5 | 30 490 séries, 12 niveaux et trois fenêtres de 28 jours. WRMSSE moyen de 0,8542 pour la référence J−28 |
| Contrôle qualité | 12 tâches réussies lors du run complet. Au test de rejet, huit tâches ont été bloquées et quatre rapports sont restés intacts |
| CDC et supervision | 20 événements rejoués, 21 lignes actives conservées, correction et reprise vérifiées. Alerte déclenchée puis résolue |
| Réapprovisionnement | Classement motivé, comparaison A/B et brouillon exportable par magasin. Vérifiés sur la VM et dans la copie HTML |

Les entrées sont des ventes M5 historiques. Les quantités en stock, les ruptures et les commandes restent simulées. Les scripts de préparation utilisent les CSV M5 obtenus depuis la source du jeu de données. Le fichier `.env.example` est le gabarit de configuration.

Le dossier `preuves/` rassemble les manifestes, les résultats et les contrôles. La vérification complète des scores par série nécessite les deux fichiers `rmsse_by_series.csv.gz`, inclus dans l’archive complète.

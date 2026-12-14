# Sprint 3 Airflow et preuve d’exécution

Le DAG manuel `smartstock_finite_pipeline` orchestre les traitements finis. Le consommateur Spark Structured Streaming garde son propre cycle de vie. Le backtest M5 à 28 jours et l’enregistrement de ses artefacts disposent du DAG séparé `smartstock_m5_benchmark`.

```mermaid
flowchart LR
  A[Contrôle des sources] --> B[Ingestion Bronze] --> C[Audit Bronze]
  C --> D[Qualité et Silver] --> E[Audit de réconciliation]
  E --> F[Tables Gold] --> G[Variables de prévision] --> H[Prévision et MLflow]
  H --> I[Réapprovisionnement] --> J[Audit de publication]
  J --> K[Publication Superset] --> L[Rapport métier]
```

La VM de recette possède Superset et active l’étape de publication par `SMARTSTOCK_AIRFLOW_PUBLISH_BI=true`. Un environnement sans ces services passe de l’audit de publication au rapport métier. L’étape Superset charge PostgreSQL dans une transaction, puis interroge les quatre vues avec le rôle de lecture. Les secrets de connexion sont transmis à l’opérateur Docker via son environnement privé.

## Preuves par exécution

Chaque tâche de traitement écrit un fichier par tentative contenant l’identifiant Airflow, l’heure de début et de fin, le statut, les entrées ainsi que les cardinalités et versions Delta avant et après écriture. La lecture des compteurs utilise les fichiers actifs du journal Delta, y compris les checkpoints classiques. Le manifeste et le rapport d’une exécution réussie restent dans `data/lakehouse/reports/runs/`. Le pointeur `airflow_run_latest.json` n’avance qu’après vérification des preuves.

- [Manifeste de la recette réussie](../livrables/preuves/sprint3/manifest.json)
- [Rapport métier](../livrables/preuves/sprint3/business_report.md)
- [États Airflow](../livrables/preuves/sprint3/final-tasks.json) et [vérification](../livrables/preuves/sprint3/verification.json)

## Contrôle bloquant

La VM de recette contient une vente synthétique invalide. Le run `marwa_sprint3_gate` utilisait `{"max_invalid_rows":0}`. Le contrôle qualité a échoué aux deux tentatives. Les huit tâches à l’aval ont été bloquées. La version de Silver et les empreintes des rapports déjà publiés sont restées identiques. Les 191 300 lignes valides du lot ont attendu une exécution autorisée.

Le run `marwa_sprint3_final` utilisait `{"max_invalid_rows":1}` pour mettre la ligne synthétique en quarantaine tout en publiant le lot valide. Le manifeste associe l’exécution à une révision Git, aux fichiers source et à l’artefact du modèle MLflow.

[Preuve du refus qualité](../livrables/preuves/sprint3/gate-evidence.json) et [contrôle des empreintes](../livrables/preuves/sprint3/gate-checksums.txt).

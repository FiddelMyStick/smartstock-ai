# Sprint 4 Démonstration et gouvernance

## Reprise du flux CDC

La recette démarre le consommateur Spark avec le checkpoint de la démo, puis rejoue 20 événements déjà présents dans Bronze. Les offsets avancent et Bronze conserve 21 lignes actives. Une correction de HOBBIES_1_001 change ensuite la quantité de 0 à 7. La mise à jour est observée dans Delta et la valeur 0 est rétablie et observée à son tour.

Le connecteur émet une suppression avec une image `after` vide et `tombstones.on.delete=false`. Le consommateur conserve les lignes actives existantes pour ce type d’événement. Le replay de recette vérifie les insertions et les modifications.

[Preuve du checkpoint, du doublon et de la correction](../livrables/preuves/sprint4/cdc-verification.json).

## Alerte du contrôle qualité

Prometheus déclenche `SmartStockAirflowQualityGateRejected` lorsqu’un rejet récent est plus récent que la dernière publication réussie, pendant au moins 30 secondes. Le tableau de bord Grafana **SmartStock Pipeline et alertes** affiche les alertes actives, les métriques CPU et mémoire de la VM et les indicateurs du flux. Le test observe les états `pending`, `firing` et `inactive` autour des deux exécutions du Sprint 3.

[Cycle de l’alerte](../livrables/preuves/sprint4/alert-lifecycle.json) et [vérification Grafana](../livrables/preuves/sprint4/grafana-verification.json).

## Scénario et traçabilité

Sur `/inventory`, l’utilisateur choisit un produit, puis règle le stock simulé, la quantité déjà en commande, le délai et la couverture cible. Le scénario HOBBIES_1_019 de la soutenance fait passer la commande suggérée de 67 à 95 unités lorsque le délai passe de 2 à 5 jours. Le manque simulé avant livraison atteint alors 28 unités. Superset expose également les champs de réapprovisionnement dans sa vue de stock.

Le [manifeste Airflow](../livrables/preuves/sprint3/manifest.json) identifie la révision du code, les empreintes SHA-256 des fichiers M5, le périmètre produit–magasin, la date limite d’entraînement, la métrique, la date cible et l’artefact MLflow. Le catalogue OpenMetadata permet de remonter de la table de scénarios aux tables Gold.

[Recette navigateur](../livrables/preuves/sprint4/interface-recette.json) et [vérification de la publication](../livrables/preuves/sprint4/lineage-verification.json).

# Sprint 5 — Décisions de réapprovisionnement

## Classer les risques

Ouvrir **Réapprovisionnement** sur le tableau de bord (port 8501). La liste place d’abord les références dont le stock simulé est insuffisant avant la livraison. Dans chaque groupe, la couverture la plus courte passe en premier, puis le plus grand manque départage les égalités. La colonne **Priorité** affiche le niveau de risque et le motif. Le classement se met à jour quand le scénario courant est modifié.

## Comparer deux scénarios

1. Choisir le produit **HOBBIES_1_019** au magasin **CA_1**.
2. Fixer le stock en main à **20**, le stock déjà en commande à **0**, la cible à **7 jours** et le délai à **2 jours**.
3. Ouvrir **Comparer deux scénarios** et fixer le délai de la variante B à **5 jours**.

Le scénario A suggère **67 unités** et prévoit **0 unité manquante** avant livraison. Le scénario B suggère **95 unités** et prévoit **28 unités manquantes**. Les quatre paramètres de B sont indépendants après modification. Le bouton **Copier A** recale la variante sur le scénario courant.

## Préparer le brouillon

Cocher les références, puis suivre **Voir le brouillon**. Choisir un magasin, ajuster les quantités et cliquer sur **Exporter le brouillon**. Le CSV contient la date de prévision, la quantité suggérée par le scénario A et la quantité retenue dans le brouillon. Par exemple, une suggestion de **67** peut être enregistrée dans le CSV avec une quantité retenue de **71**. Les sélections, les variantes et les quantités sont conservées en mémoire jusqu’au rechargement de la page. Le CSV permet de garder le brouillon simulé.

## Vérification

Le test navigateur couvre la liste des **100 références** de la démo, la comparaison A/B, la validation des quantités, l’export et l’affichage à **390 px**. La séparation des exports entre magasins est vérifiée avec deux magasins dans un jeu de test. [Résultats du test](../livrables/preuves/sprint5/interface-recette.json).

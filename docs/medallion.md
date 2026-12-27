# SmartEnergy AI — Prétraitement et analyse Spark SQL

## Données et stockage

| Couche | Emplacement dans Docker | Contenu |
| --- | --- | --- |
| Bronze | `/data/parquet/indicators` | Parquet de l’étape 3 avec les valeurs brutes, le statut source, la coordonnée Excel, le fichier d’entrée et le timestamp UTC d’ingestion |
| Silver | `/data/medallion/snapshots/<empreinte>/silver` | Tables `accepted`, `rejected` et `historical_reference` |
| Gold | `/data/medallion/snapshots/<empreinte>/gold` | Une table Parquet par requête Spark SQL |

La clé métier est `(indicator_id, period)`. L’identifiant provient de la ligne du classeur et évite de confondre deux mesures homonymes de rubriques différentes. La colonne `indicator` conserve le libellé préparé et `indicator_normalized` normalise les espaces Unicode. La référence 2010–2015 conserve son statut et sa provenance dans Silver. Le calcul des écarts la joint par identifiant du barrage avec une valeur admissible en pourcentage.

Le job vérifie le schéma réellement lu, l’empreinte SHA-256 du classeur, les cellules normalisées extraites du XLSX et la correspondance exacte entre Bronze et les cinq fichiers préparés, provenance comprise. Les montages Bronze, classeur et lots préparés sont en lecture seule pour le traitement.

## Règles Silver

- Valider l’identifiant et ses rubrique, unité et libellé attendus, ainsi que la correspondance entre la position et la période métier.
- Rejeter les occurrences d’une clé métier dupliquée sans en retenir arbitrairement une. Conserver toutes les lignes rejetées et l’ensemble de leurs motifs dans `rejection_reasons`.
- Garder les valeurs nulles, les erreurs Excel et les marqueurs textuels avec leur statut d’origine. Les zéros déjà présents dans la source sont conservés.
- Exiger des valeurs numériques finies. Les pourcentages de structure et de remplissage doivent être compris entre 0 et 100. La croissance de la production électrique `r29` ainsi que le déficit énergétique `r26` sont des mesures signées. Les autres volumes et quantités attendus sont non négatifs.

## Requêtes et lecture des résultats

Les requêtes de [queries.sql](../src/transformations/queries.sql) s’exécutent sur les vues temporaires `chronological_periods`, `classified_observations`, `accepted_observations` et `historical_reference`. Chaque résultat devient également une vue, puis une table Gold Parquet.

| Requête | Calcul |
| --- | --- |
| `observations_by_period` | Comptage des cellules, avec acceptation et rejet par période |
| `quality_by_period_section` | Taux d’acceptation calculé sur toutes les cellules de la période et de la rubrique |
| `electricity_trend` | Consommation nationale `r35` en millions de kWh. `LAG` sur le calendrier complet, différences absolues et relatives. Le premier résultat de variation et toute comparaison sans base exploitable restent nuls |
| `dam_analytics` | Quatre séries individuelles `r46` à `r49`, taux observé, référence du même barrage et écart en points de pourcentage |
| `dam_trend_and_ranking` | `LAG` par barrage et ordre chronologique, écart entre périodes adjacentes et `DENSE_RANK` décroissant par période, ex æquo au même rang |
| `dam_summary` | Minimum, maximum et moyenne arithmétique des observations valides par barrage |
| `dam_attention` | Seuils illustratifs. Niveau critique sous 20 %. Niveau faible de 20 % inclus à 40 % exclus. Ces seuils servent à la démonstration académique |
| `dam_feature_distributions` | Effectifs, valeurs distinctes, quartiles, moyenne et écart-type d’échantillon des variables candidates |
| `dam_feature_correlations` | Corrélations de Pearson entre taux observé, référence et écart |

Les agrégations de mesures restent dans une même unité. Les taux par barrage sont des descriptions d’observations, sans pondération par capacité. L’indicateur national publié `r45` est distinct des quatre individus. Les trois variables du tableau ML sont liées par `écart = taux observé − référence`. La référence prend une valeur fixe par barrage. L’échantillon contient des mesures répétées sur les mêmes barrages, ce qui limite l’interprétation des corrélations. Aucun modèle n’est ajusté à cette étape.

## Publication et contrôle du rejeu

L’empreinte d’un snapshot combine le contenu Bronze, le hash du classeur et les fichiers du traitement. Le job écrit et relit toutes les tables Parquet dans un répertoire temporaire sur le même volume, puis publie le répertoire complet par renommage. Pour la même entrée et le même code, une réexécution vérifie les empreintes des tables existantes et ne rajoute aucune ligne. Un nouveau contenu Bronze ou une modification du code produit un autre snapshot.

Le test vérifie en plus, à partir du classeur, les comptes d’acceptation, les valeurs des deux séries, les jointures historiques, les variations, les classements et les seuils. Voir les commandes PowerShell dans le [README](../README.md).

## Validation sur le volume Bronze de l’étape 3

Les deux exécutions sur `smartenergy-ai-test-c742859b` ont produit les mêmes résultats pour les neuf requêtes. La première a publié 3 tables Silver et 9 tables Gold. La seconde a relu les 12 tables dans le même snapshot et confirmé la même empreinte de contenu pour chacune. Les 180 lignes Bronze se répartissent en 143 acceptées et 37 rejetées, dont 17 cellules vides et 20 erreurs Excel, avec zéro doublon de clé métier. Les 20 couples barrage–période ont chacun une référence historique valide. L’empreinte du fichier original téléchargé a été contrôlée avant et après les traitements. [Journal d’exécution et résultats complets](resultats-etape-4.jsonl)

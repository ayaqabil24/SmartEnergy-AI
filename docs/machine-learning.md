# SmartEnergy AI — Clustering exploratoire des barrages

## Données et protocole

Le point de départ est la table `gold/dam_analytics` du snapshot Gold validé à l’étape 4. Elle contient une ligne par barrage et par période, soit quatre barrages sur cinq périodes, avec 20 clés distinctes. Le nom et l’identifiant du barrage, la période et la référence restent disponibles pour la lecture métier. Le pipeline n’assemble que les colonnes numériques explicitement sélectionnées.

| Configuration | Variables et transformation |
| --- | --- |
| A | Taux observé en %. `VectorAssembler`, puis K-means |
| B | Écart à la référence en points de pourcentage. `VectorAssembler`, puis K-means |
| C | Taux et écart. `VectorAssembler`, puis `StandardScaler` centré et réduit avant K-means |

Dans chaque configuration, trois nombres de clusters (`k = 2, 3, 4`) sont testés avec les graines `11`, `23` et `47`. L’initialisation est `k-means||` avec deux étapes. Les réglages fixes sont `maxIter = 40`, `tol = 10⁻⁶`, la distance euclidienne et le solveur `row`. Pour C, les centroïdes sont reconvertis dans les unités originales avec les paramètres du scaler ajusté à chaque entraînement.

La silhouette est calculée par `ClusteringEvaluator` avec la distance euclidienne au carré. Le coût est la somme des distances au centroïde au carré dans l’espace utilisé par le modèle, vérifiée à partir des vecteurs et des affectations. Il s’exprime en `%²` pour A, en points² pour B et sur l’échelle standardisée pour C. Les coûts sont donc à comparer à l’intérieur d’une configuration et d’un jeu d’entraînement. Les deux métriques sont **internes et calculées sur l’échantillon d’ajustement**. [ClusteringEvaluator](https://spark.apache.org/docs/4.0.1/api/python/reference/api/pyspark.ml.evaluation.ClusteringEvaluator.html) · [KMeansSummary](https://spark.apache.org/docs/4.0.1/api/python/reference/api/pyspark.ml.clustering.KMeansSummary.html)

L’indice de Rand ajusté (ARI) compare les partitions indépendamment des identifiants numériques des clusters. Les trois paires de graines sont comparées pour chaque configuration et `k`. La sensibilité est mesurée à la graine `23` par retrait successif des cinq périodes, puis des quatre barrages. Chaque essai réajuste le pipeline complet sur 16 ou 15 lignes et compare ses affectations sur les clés communes au modèle complet de même graine. Les observations retirées ne sont pas scorées dans ce protocole de stabilité. Un ARI de `1` indique une partition identique et un ARI proche de `0` indique un accord proche de celui attendu par hasard. Les groupes d’une ou deux lignes sont signalés comme petits pour cet échantillon.

## Résultats des expérimentations

Les triplets suivent l’ordre des graines `11 / 23 / 47`. Les effectifs sont donnés dans l’ordre croissant du centroïde sur la première variable. L’ARI minimal résume le cas le moins stable de chaque ensemble de comparaisons.

| Config. | k | Silhouettes | Coûts | Effectifs | ARI min. graines | ARI min. retrait période | ARI min. retrait barrage |
| --- | ---: | --- | --- | --- | ---: | ---: | ---: |
| A | 2 | 0,7259 / 0,7259 / 0,7259 | 2 700,59 / 2 700,59 / 2 700,59 | 6–14 / 6–14 / 6–14 | 1,000 | −0,068 | 1,000 |
| **A** | **3** | **0,8326 / 0,8326 / 0,8326** | **752,88 / 752,88 / 752,88** | **6–11–3 / 6–11–3 / 6–11–3** | **1,000** | **0,415** | **0,714** |
| A | 4 | 0,8128 / 0,7813 / 0,7813 | 316,77 / 366,45 / 366,45 | 5–6–6–3 / 6–8–3–3 / 6–8–3–3 | 0,513 | 0,427 | 0,756 |
| B | 2 | 0,8242 / 0,8242 / 0,8060 | 3 853,37 / 3 853,37 / 3 881,57 | 7–13 / 7–13 / 9–11 | 0,622 | 1,000 | 0,297 |
| B | 3 | 0,7366 / 0,7366 / 0,7571 | 1 790,86 / 1 790,86 / 1 833,43 | 7–5–8 / 7–5–8 / 6–4–10 | 0,631 | 0,437 | 0,851 |
| B | 4 | 0,7754 / 0,7406 / 0,6906 | 1 174,46 / 1 127,28 / 1 112,55 | 3–4–3–10 / 7–3–8–2 / 6–4–7–3 | 0,520 | 0,541 | 0,401 |
| C | 2 | 0,7532 / 0,7128 / 0,7532 | 10,86 / 11,37 / 10,86 | 7–13 / 10–10 / 7–13 | 0,464 | 0,350 | 0,316 |
| C | 3 | 0,6975 / 0,6975 / 0,6702 | 4,81 / 4,81 / 5,07 | 6–8–6 / 6–8–6 / 6–6–8 | 0,702 | 0,370 | 0,506 |
| C | 4 | 0,7391 / 0,7615 / 0,7615 | 2,47 / 2,39 / 2,39 | 6–5–6–3 / 6–4–7–3 / 6–4–7–3 | 0,852 | 0,393 | 0,796 |

A avec `k=3` donne trois niveaux lisibles directement en pourcentage, un ARI de `1` sur les trois paires de graines et aucun cluster de moins de trois lignes sur l’échantillon complet. Avec `k=2`, le groupe de 14 fusionne les niveaux intermédiaire et haut et la partition peut fortement changer au retrait d’une période. Avec `k=4`, A divise davantage l’échantillon et produit des partitions moins stables entre graines. B avec `k=2` reste stable aux retraits de périodes mais change avec la graine et au retrait d’un barrage. C avec `k=4` garde un ARI minimal de `0,796` au retrait d’un barrage, mais peut produire un singleton dans les essais de sensibilité et donne des groupes plus difficiles à lire sur deux variables corrélées. B avec `k=4` donne un groupe de deux lignes avec la graine `23` sur l’échantillon complet. Les retraits produisent un singleton pour A et C avec `k=4`.

Pour A avec `k=3`, les retraits les plus perturbateurs concernent **2015/16** (ARI `0,415`) et **Idriss 1er** (ARI `0,714`). Le groupe haut ne contient que trois lignes. Sur les clés communes, son meilleur recouvrement de Jaccard avec un groupe réajusté descend à `1/3` en retirant 2017/18 ou Idriss 1er. Le groupe bas est mieux conservé, avec un minimum de `5/6` au retrait d’une période et de `1` au retrait d’un barrage. Le registre détaille les centroïdes dans les unités originales, les effectifs, les affectations et les comparaisons pour chaque essai. [Registre complet des 108 essais](resultats-etape-5-experiences.json)

## Interprétation et limites

Les centroïdes de **19,28 %**, **49,15 %** et **77,90 %** ont conduit aux libellés descriptifs *Remplissage bas*, *Remplissage intermédiaire* et *Remplissage haut*. Les seuils de 20 % et 40 % servent à une comparaison descriptive. Le groupe bas comprend cinq taux sous 20 % et le taux de 30,3 % d’Al Massira en 2017/18. Le groupe intermédiaire inclut le taux de 39,4 % d’Idriss 1er en 2016/17. Le groupe haut est entièrement au-dessus de 40 %.

L’échantillon contient des mesures répétées sur quatre barrages et cinq périodes, avec seulement trois situations dans le groupe haut retenu. Les scores évaluent la séparation et la stabilité des niveaux observés dans cet échantillon. L’usage du modèle est descriptif et rétrospectif. Les libellés et recommandations sont indicatifs et propres à l’analyse.

## Persistance et contrôles

Les modules `src/ml/experiment.py` et `src/ml/publish.py` permettent d’exécuter toute la grille, de comparer un nouveau calcul au registre existant, puis de publier une décision explicite renseignée dans `src/ml/decision.json`. Le traitement vérifie le SHA-256 du classeur et l’empreinte du Parquet Gold, les 20 clés métier, la dimension et la finitude des vecteurs, les métriques, le contenu des tables et les affectations après rechargement du pipeline complet.

| Emplacement sous `/data/ml` | Contenu |
| --- | --- |
| `experiments` | Registre JSON versionné des 27 essais complets et des 81 essais de sensibilité |
| `snapshots/<empreinte>/model` | `PipelineModel` MLlib sauvegardé |
| `snapshots/<empreinte>/manifest.json` | Sélection, paramètres, métriques, empreinte du classeur et version Gold source |
| `snapshots/<empreinte>/gold/dam_cluster_assignments` | Affectations, mesures d’origine, métadonnées de lecture et bande illustrative |
| `snapshots/<empreinte>/gold/dam_cluster_summary` | Centroïdes, tailles, statistiques de remplissage et interprétation |
| `snapshots/<empreinte>/gold/dam_cluster_experiments` | Grille complète en Parquet avec centroïdes, tailles, affectations et ARI de sensibilité |

Les artefacts sont écrits dans le volume Docker persistant `ml_artifacts`. La publication est atomique et, pour les mêmes entrées et le même code, une relance vérifie les artefacts présents. Voir les [commandes PowerShell](../README.md).

Les deux passages sur la grille complète ont donné le même registre. Les deux publications ont conservé les mêmes 20 affectations uniques et les mêmes 3 synthèses. La seconde a réutilisé le snapshot `5125a01bbe87cd110627b904fbe1e93c2cf9394948a6a25b959ce93cee4a716c` en rechargeant le pipeline et en comparant les vecteurs, les affectations et les trois tables Gold. Le SHA-256 du fichier original téléchargé est resté identique. [Journal de publication et affectations](resultats-etape-5-publication.jsonl)

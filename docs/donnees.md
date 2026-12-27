# SmartEnergy AI — Dictionnaire des données

La source est le classeur **Indicateurs sectoriels – Énergie et eau 2010–2020**, publié par le Ministère de l’Économie et des Finances sous licence ODbL. La feuille `Energie & eau` fournit une moyenne de référence et cinq périodes d’observation. Les 36 lignes chiffrées de la feuille sont conservées, y compris la ligne de structure des importations et ses zéros tels qu’enregistrés dans le classeur. [Ressource officielle](https://data.gov.ma/data/dataset/indicateurs-sectoriels-energie-et-eau-2010-2020/resource/354ca9a3-04ad-45e8-97d4-9ff2ddab543b)

## Réutilisation

Les résultats publiés, dont [les expériences K-means](resultats-etape-5-experiences.json), proviennent de cette base sous [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/). Les transformations sont fournies dans [la préparation](../src/collection/prepare.py), [les traitements Spark](../src/transformations/) et [les expériences](../src/ml/). Les bases dérivées mises à disposition dans le cadre de ce projet relèvent de la même licence. Pour les redistribuer, conserver les mentions de source et de licence et fournir la base dérivée lisible par machine ou les instructions et fichiers permettant de la reconstituer conformément aux sections 4.4 et 4.6. La licence des données ne confère pas de licence sur le code du projet.

## Champs

| Champ | Type JSON | Sens |
| --- | --- | --- |
| `indicator_id` | chaîne | Identifiant stable dérivé du numéro de ligne de la feuille |
| `indicator` | chaîne | Libellé affiché par le classeur |
| `section` | chaîne | Rubrique métier, utile pour distinguer les libellés répétés |
| `unit` | chaîne | `pct`, `millier_tep`, `million_kwh` ou `million_m3` |
| `period` | chaîne | Libellé de période tel qu’enregistré dans le classeur |
| `period_type` | chaîne | `historical_average` ou `observation` |
| `period_order` | entier | `0` pour la référence, `1` à `5` pour les observations |
| `value` | nombre ou `null` | Valeur numérique enregistrée dans le XLSX, y compris le résultat mis en cache des formules |
| `quality` | chaîne | `valid`, `blank`, `excel_error` ou `text_marker` |
| `source_value` | chaîne ou `null` | Valeur textuelle d’origine, y compris `#DIV/0!` et `-` |
| `source_cell` | chaîne | Coordonnée dans `Energie & eau` pour remonter à la source |

La clé est `(indicator_id, period)`. La référence reste séparée des lots chronologiques. Pour les cellules vides, les erreurs Excel et le tiret, `value` vaut `null` et `quality` garde la cause. Les variations d’un taux seront exprimées en points de pourcentage. Les agrégations devront conserver l’unité et la granularité de l’indicateur.

## Vues décisionnelles

- **Consommation électrique.** Suivre `r35` en millions de kWh sur les cinq périodes et afficher la moyenne 2010–2015 comme repère. Calculer les écarts ainsi que les variations entre périodes consécutives.
- **Barrages.** Analyser `r46` à `r49` individuellement. `r45` représente l’indicateur global publié, à afficher à part. Pour K-means, utiliser le taux observé et son écart à la référence du même barrage. Ajuster la standardisation avec le modèle d’exploration, vérifier la silhouette et examiner la stabilité par période. Pour toute évaluation sur une période tenue à l’écart, ajuster la standardisation et les centres uniquement sur les périodes d’entraînement. L’échantillon de 20 observations sert à décrire des situations de remplissage.

# SmartEnergy AI — Notebook académique Jupyter

Le [notebook exécuté](../notebooks/SmartEnergy_AI_Analyse_Decisionnelle.ipynb) présente la problématique, le dataset officiel, le rejeu, la chaîne de qualité, les neuf requêtes SQL puis l'analyse exploratoire MLlib. Les tableaux et figures sont conservés dans le fichier `.ipynb`.

## Exécuter depuis PowerShell

Le service `notebook` possède sa propre image Python 3.11.14, Java 17, PySpark 4.0.1 et Spark `local[2]`. Les dépendances principales sont nbconvert 7.16.6, nbformat 5.10.4, ipykernel 6.29.5, pandas 2.2.3 et Matplotlib 3.10.3. Le conteneur utilise la paire de snapshots de `smartenergy-ai-e2e-d1fb5188` publiée à l'étape 8. Le classeur, les preuves et les volumes Bronze, Medallion et ML sont montés en lecture seule. Le rejeu et son checkpoint utilisent un dossier temporaire interne au conteneur.

```powershell
$projet = 'smartenergy-ai-e2e-d1fb5188'
docker compose -p $projet build notebook
docker compose -p $projet run --rm --no-deps notebook
```

La commande exécute toutes les cellules dans leur ordre et remplace uniquement la copie locale du notebook par sa version enrichie des sorties. Ouvrir le `.ipynb` dans un lecteur Jupyter ou un éditeur compatible. Le service de démonstration fonctionne séparément. Si les volumes de référence doivent être recréés, lancer le [test isolé de l'étape 8](validation-technique.md), mettre le nouvel identifiant de projet dans la cellule qui choisit l'événement `snapshots`, puis utiliser ce même identifiant dans la commande Compose.

Le notebook présente le rejeu historique de cinq lots et une reprise contrôlée de checkpoint. L'évaluation K-means utilise les lignes d'ajustement et le pipeline déjà publié. Les seuils hydriques sont illustratifs et le petit échantillon limite la stabilité des groupes. Les métriques de robustesse proviennent du registre existant. [Journal de l'étape 9](resultats-etape-9.jsonl)

## Résultats de l'exécution finale

| Contrôle | Résultat |
| --- | --- |
| Cellules | 40 au total, dont 19 cellules de code exécutées dans l'ordre, 0 erreur |
| Sorties sauvegardées | 24 tableaux HTML et 2 figures, dont une figure à deux panneaux |
| Rejeu et checkpoint | 5 lots de 36 observations, une requête conservée entre deux exécutions |
| Qualité | 180 Bronze, 143 acceptées, 37 rejetées, 0 doublon |
| Spark SQL | 9 résultats calculés et contrôlés |
| MLlib | 20 observations, 108 essais relus, A avec k=3 et graine 23 |
| Évaluation | Silhouette interne 0,8325546137, effectifs 6 / 11 / 3 et centroïdes 19,28 / 49,15 / 77,90 % |
| Durée | 69,997 s de bout en bout, dont 61,0 s mesurées dans le carnet. Premier passage réussi en 81,839 s |

L'empreinte du classeur téléchargé a été vérifiée avant et après les deux exécutions. Les contrôles finaux ont confirmé FastAPI prêt, Streamlit en HTTP 200 et le snapshot ML principal attendu. [Preuves JSON Lines](resultats-etape-9.jsonl)

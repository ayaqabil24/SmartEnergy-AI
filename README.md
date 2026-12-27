# SmartEnergy AI

**Coautrices — Aya Qabil et Loubna Rhoufal** · EMSI · IA & Data

SmartEnergy AI étudie les indicateurs énergétiques et hydriques du Maroc. Le projet suit l’évolution de la consommation électrique nationale et explore les situations de remplissage de quatre barrages suivis dans la source officielle.

## Source et droits sur les données

Les analyses et les résultats de ce dépôt utilisent les [Indicateurs sectoriels – Énergie et eau 2010–2020](https://data.gov.ma/data/dataset/indicateurs-sectoriels-energie-et-eau-2010-2020) du ministère de l’Économie et des Finances du Maroc, disponibles sous [Open Database License 1.0](https://opendatacommons.org/licenses/odbl/1-0/). Le classeur se télécharge séparément. Voir la [notice de réutilisation](docs/donnees.md) pour les transformations et le partage des bases dérivées.

## Collecter et préparer le classeur sous PowerShell

La préparation utilise Python 3.10 ou ultérieur et sa bibliothèque standard. Depuis la racine du projet, exécuter la commande suivante avec le classeur déjà téléchargé.

```powershell
python -B .\src\collection\prepare.py --source "$env:USERPROFILE\Downloads\indicateurs-sectoriels-energie-et-eau.xlsx"
```

Le script vérifie l’empreinte SHA-256 de la version retenue et en conserve une copie brute dans `data/raw/`. Le fichier téléchargé reste à son emplacement d’origine. Une fois la copie brute présente, la commande est aussi exécutable sans `--source`.

| Sortie | Contenu |
| --- | --- |
| `data/prepared/manifest.json` | Provenance, licence, empreinte et couverture |
| `data/prepared/reference.jsonl` | 36 cellules de référence pour la moyenne 2010–2015 |
| `data/prepared/replay/period-01.jsonl` à `period-05.jsonl` | 5 fichiers de 36 cellules pour les périodes 2015/16 à 2019/20 |

Le [dictionnaire des données](docs/donnees.md) décrit les champs, les valeurs manquantes et la préparation des deux analyses. [Fiche officielle du jeu de données](https://data.gov.ma/data/fr/dataset/indicateurs-sectoriels-energie-et-eau-2010-2020)

## Architecture retenue

Le simulateur publiera les cinq lots dans un volume Docker partagé. Spark Structured Streaming appliquera un schéma explicite, conservera les checkpoints et alimentera les agrégats Spark SQL. Spark MLlib exécutera le clustering exploratoire en batch. FastAPI exposera les résultats Spark au dashboard Streamlit. Un notebook Jupyter reprendra le flux de préparation et d’analyse. Docker Compose orchestrera ces services depuis PowerShell sous Windows.

## Ingestion Docker et Spark Structured Streaming

Le conteneur Debian fixe Python **3.11.14**, Java Temurin **17.0.18+8** et PySpark **4.0.1**. Spark utilise `local[2]`, un tas JVM de 768 Mio et le fuseau UTC. Docker Desktop doit répondre avec un moteur Linux depuis PowerShell. Aucune distribution Ubuntu n’est à installer sur Windows. Lance les commandes à la racine du projet, après la préparation du classeur.

```powershell
docker info --format '{{.OSType}}'
docker compose version
docker compose config --quiet
docker compose build spark
docker compose run --rm --no-deps spark python -m src.streaming.spark_job smoke
```

Le smoke test compte les lignes de référence avec Spark SQL et instancie l’estimateur MLlib `KMeans` sans l’entraîner.

### Démonstration de la reprise

```powershell
.\scripts\test-ingestion.ps1 -SkipBuild
```

Le test crée un projet Compose isolé. Il publie deux lots, attend leurs événements Spark, arrête puis relance le service en réutilisant ses volumes. Le rejeu complet ignore les deux fichiers déjà publiés et dépose les trois suivants. Le test affiche les statistiques `micro_batch` mesurées par Spark, exige le même identifiant de requête après redémarrage et contrôle le Parquet une fois le streaming arrêté. Les critères attendus sont cinq micro-lots de 36 lignes, 180 lignes dans le Parquet, aucune clé métier dupliquée et une comparaison exacte avec les lots source. Les conteneurs de streaming sont arrêtés en fin de test et les volumes sont conservés pour inspection.

### Ingestion manuelle

```powershell
docker compose up -d --wait --wait-timeout 120 spark
docker compose exec -T spark python -m src.streaming.replay --interval 4
docker compose logs --no-color spark
```

Après les cinq événements `micro_batch`, arrêter le flux avant la vérification du Parquet.

```powershell
docker compose stop spark
docker compose run --rm --no-deps spark python -m src.streaming.spark_job verify
```

| Volume nommé | Rôle |
| --- | --- |
| `inbox` | Dépôt atomique des fichiers `period-*.jsonl`, avec un fichier au maximum par micro-lot |
| `checkpoints` | Journal des offsets et commits de la requête de streaming |
| `parquet` | Données ingérées et journal du puits Parquet |

Le dossier préparé est monté en lecture seule. La référence reste dans `reference.jsonl`. Le flux ajoute `ingested_at_utc` et `input_file`, et conserve `period`, `quality`, `source_value` et les valeurs `null`. Le healthcheck vérifie que la requête active continue de publier un signal de vie. Pour une démonstration à neuf, le script de test crée un autre projet Compose avec des volumes distincts.

## Spark SQL et architecture Medallion

Utiliser le nom du projet Compose qui contient les 180 lignes Bronze validées. Le nom ci-dessous correspond à la démonstration de l’étape 3. Pour des lots ingérés dans le projet principal, utiliser `smartenergy-ai`.

```powershell
$projet = 'smartenergy-ai-test-c742859b'
docker compose -p $projet build transformations
docker compose -p $projet run --rm --no-deps transformations
# Relancer pour contrôler la reproductibilité et la réutilisation du même snapshot
docker compose -p $projet run --rm --no-deps transformations
```

Le job lit Bronze et le classeur en lecture seule, contrôle les 180 observations et publie Silver et Gold sur le volume `medallion`. Les événements JSON `source_verified`, `quality_verified`, `snapshot_verified` et `sql_result` exposent les contrôles et les résultats mesurés. Le champ `reused` du snapshot indique si ses données Parquet existantes ont été vérifiées sans réécriture.

- [Documentation technique du traitement](docs/medallion.md)
- [Requêtes Spark SQL exécutées](src/transformations/queries.sql)
- [Résultats et preuves des deux exécutions Docker](docs/resultats-etape-4.jsonl)

## Clustering exploratoire Spark MLlib

Le service `ml` lit le snapshot Gold validé en lecture seule. Utiliser le même projet Compose que celui qui contient ce snapshot. Depuis PowerShell, les deux commandes Python conteneurisées exécutent la grille expérimentale, puis publient le pipeline retenu et ses trois tables Gold.

```powershell
$projet = 'smartenergy-ai-test-c742859b'
$gold = 'a15eb1702125b490e9394342d4df6962404bf958879ed2643463c1641098947c'
docker compose -p $projet build ml
docker compose -p $projet run --rm --no-deps ml python -m src.ml.experiment --gold-snapshot $gold
docker compose -p $projet run --rm --no-deps ml python -m src.ml.publish --gold-snapshot $gold
```

Une réexécution de la grille recalcule et compare le registre complet. Une réexécution de la publication vérifie les affectations du pipeline rechargé et les empreintes des tables du snapshot ML existant. Le volume `ml_artifacts` conserve le registre, le `PipelineModel`, les manifestes et les tables Parquet de l’étape 5. [Documentation du clustering exploratoire](docs/machine-learning.md)

## Backend FastAPI et Spark

Le service `api` utilise les snapshots Gold et ML validés, montés en lecture seule dans le même projet Compose. Démarrer depuis la racine avec PowerShell.

```powershell
$projet = 'smartenergy-ai-test-c742859b'
docker compose -p $projet build api
docker compose -p $projet up -d --wait --wait-timeout 150 api
Invoke-RestMethod 'http://127.0.0.1:8000/ready'
docker compose -p $projet exec -T api python -m app.api.test_http
```

Le [Swagger local](http://127.0.0.1:8000/docs) et la [spécification OpenAPI](http://127.0.0.1:8000/openapi.json) sont disponibles lorsque le backend tourne. La [documentation de l’API](docs/api.md) décrit les filtres, les artefacts, les réponses et les tests de disponibilité. Les [preuves des tests Docker](docs/resultats-etape-6.jsonl) incluent les mesures de latence et les réponses des scénarios dégradés.

## Dashboard décisionnel Streamlit

Depuis PowerShell, démarrer le dashboard dans le projet Compose qui contient les snapshots validés. Compose attend que FastAPI soit prêt avant de lancer Streamlit.

```powershell
$projet = 'smartenergy-ai-test-c742859b'
docker compose -p $projet up -d --build --wait --wait-timeout 160 dashboard
docker compose -p $projet exec -T dashboard python test_app.py
```

Ouvrir [le dashboard local](http://127.0.0.1:8501). Les sept pages, les filtres, le simulateur, les commandes et les preuves de rendu sont décrits dans la [documentation du dashboard](docs/dashboard.md).

## Validation end-to-end et démonstration

Pour lancer depuis l’archive de dépôt sur une autre machine, suivre en priorité [LISEZMOI_DEPOT.md](LISEZMOI_DEPOT.md). La procédure restaure une copie contrôlée des artefacts sans recalcul du modèle.

```powershell
pwsh -NoProfile -File .\scripts\start-demo.ps1
pwsh -NoProfile -File .\scripts\check-health.ps1
pwsh -NoProfile -File .\scripts\collect-evidence.ps1
pwsh -NoProfile -File .\scripts\stop-demo.ps1
```

Le démarrage reprend les artefacts validés. `run-e2e.ps1` crée un projet et des volumes distincts sur les ports 18000 et 18501. Il reconstruit les données et le modèle uniquement dans cet espace. Le navigateur de test est celui installé selon la [documentation dashboard](docs/dashboard.md), avec un registre d’omission explicite si Playwright est absent.

```powershell
pwsh -NoProfile -File .\scripts\run-e2e.ps1
```

Après une interruption survenue après la publication des snapshots, reprendre le même projet isolé avec `-ResumeProject`. Le script vérifie le SHA-256 et la présence des cinq volumes, puis utilise les identifiants Gold et ML du journal. Les contrôles déjà réussis sont conservés.

```powershell
pwsh -NoProfile -File .\scripts\run-e2e.ps1 -ResumeProject smartenergy-ai-e2e-d1fb5188
```

[Déroulé jury](docs/demo.md) · [Audit et traçabilité](docs/validation-technique.md) · [Performances](docs/performances.md)

## Notebook académique et bonus Databricks

Ouvrir [SmartEnergy AI — Analyse décisionnelle](notebooks/SmartEnergy_AI_Analyse_Decisionnelle.ipynb) pour consulter le code, les résultats et les figures. Pour relancer le notebook en séquence sur les artefacts de l'essai isolé, suivre le [guide Jupyter](docs/notebook.md).

Le [portage Databricks](notebooks/SmartEnergy_AI_Databricks.ipynb) et ses [instructions Free Edition](docs/databricks.md) sont fournis séparément. L'exécution sur Databricks demande un espace de travail authentifié et un volume Unity Catalog accessible.

## Périmètre de la sauvegarde Git

Ce dépôt public contient le code, les tests et les notebooks sans sorties. Pour la démo avec restauration, remettre le dossier privé `artifacts/` à la racine. Pour recalculer les données, suivre la procédure de collecte ci-dessus. Les journaux, captures et livrables originaux restent séparés.

```mermaid
flowchart LR
  XLSX --> Python --> Spark
  Spark --> Bronze --> Silver --> Gold
  Gold --> MLlib --> FastAPI
  Gold --> FastAPI --> Streamlit
```

Sur les 20 observations, le clustering des taux de remplissage en deux groupes donne une silhouette de 0,7259 pour chacune des trois graines. Le retrait d’une période peut ramener l’indice de Rand ajusté à −0,068. Ces regroupements sont exploratoires. Voir le [protocole et les résultats](docs/machine-learning.md).

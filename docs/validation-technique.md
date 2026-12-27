# SmartEnergy AI — Audit et validation technique

## Périmètre et audit

L’audit couvre l’arborescence du projet, les dépendances et points d’entrée, les contrats OpenAPI, les traces des étapes 1 à 7 et la cohérence des volumes Compose. Aucun énoncé original du professeur n’a été trouvé dans le dossier du projet. La matrice reprend les exigences communiquées par l’utilisateur au début de la conversation.

| Constat | Traitement ou conséquence |
| --- | --- |
| L’API épingle un couple Gold/ML validé. Une nouvelle ingestion change le snapshot Bronze et les empreintes dérivées. | Le test isolé transmet les deux identifiants produits à Compose. La démonstration garde les identifiants validés. |
| Le frontend exploite uniquement FastAPI et le profil de service `dashboard` inclut son API. | Lancement conjoint avec validation Docker de la disponibilité de FastAPI avant Streamlit. |
| Le rejeu a besoin d’un répertoire préparé spécifique pour contrôler un départ propre. | Montage `SMARTENERGY_PREPARED_DIR` configurable, utilisé avec un dossier neuf par essai. |
| Les chemins absolus observés dans les journaux sont des preuves d’exécution. | Les scripts reposent sur la racine du projet, un paramètre de source et des chemins internes aux conteneurs. Le chemin de téléchargement par défaut utilise le profil Windows. |
| Les imports analytiques actifs sont utilisés par les traitements. Les bibliothèques Python installées par Streamlit restent des dépendances du framework. | Conservation des dépendances directes fixées. Les sous-dépendances Streamlit restent résolues à l’installation. |
| La recherche statique de noms et motifs de secrets n’a pas remonté de secret apparent dans les fichiers de configuration ou de code. | API et dashboard publiés sur la boucle locale. OpenAPI et les erreurs HTTP n’exposent pas les chemins internes. Ce relevé local ne remplace pas un audit de sécurité. |
| Les captures, registres ML et journaux sont des preuves. Les copies préparées des essais sont reproductibles. | Aucun artefact validé ni volume supprimé. La copie préparée de chaque essai est ignorée par Git. Les sorties d’échec restent conservées. |
| Plusieurs images partagent la même base Spark. | Leurs tailles individuelles incluent des couches partagées. Les ajouter surestimerait l’espace disque occupé. |
| Le premier essai a exécuté l’ingestion et Spark SQL, puis le comparateur a rencontré l’alias PowerShell `Compare`. | Le contrôle `silver_gold` est enregistré comme échec dans le journal. La fonction a été renommée `Compare-ResultRows`, puis les neuf sorties du premier essai ont été comparées et le scénario complet a été relancé sur de nouveaux volumes. |
| Le premier lancement de démonstration a trouvé une apostrophe typographique dans une chaîne de script PowerShell. | Les chaînes concernées ont été corrigées dans les scripts d’état, d’arrêt et de collecte, puis leur syntaxe a été revérifiée. |
| L’interruption de la session est survenue après la publication et la vérification du modèle isolé. La première tentative de reprise a aussi révélé deux chaînes PowerShell mal délimitées dans le bloc de clôture. | Correction des chaînes et ajout de `-ResumeProject`. Le script recharge la paire Gold/ML du journal et vérifie la présence des volumes avant de poursuivre les contrôles HTTP et UI. |

## Matrice de traçabilité académique

| Exigence communiquée | Fonctionnalité et fichiers | Preuve |
| --- | --- | --- |
| Dataset officiel provenant de data.gov.ma | [Source et dictionnaire](donnees.md), [collecte](../src/collection/prepare.py) | SHA-256 avant et après le test, manifeste de préparation |
| Collecte des données | Validation et transformation de la ressource XLSX locale | Journal de préparation de l’étape 8 |
| Spark Structured Streaming avec simulation de l’arrivée progressive | [Rejeu](../src/streaming/replay.py), [ingestion](../src/streaming/spark_job.py) | Micro-lots, commits, redémarrages et lecture Parquet |
| Prétraitement et agrégations avec Spark SQL | [Medallion](medallion.md), [requêtes](../src/transformations/queries.sql) | États Silver/Gold et comparaison à l’étape 4 |
| Machine Learning avec Spark MLlib et évaluation | [MLlib](machine-learning.md), [décision](../src/ml/decision.json) | Registre des essais, silhouette interne et pipeline chargé |
| Application fonctionnelle avec backend Apache Spark | [FastAPI](api.md), [code](../app/api/main.py) | Tests HTTP et contrôle Spark `local[2]` |
| Dashboard décisionnel | [Streamlit](dashboard.md), [code](../app/dashboard/main.py) | AppTest et test Chromium, CSV et captures |
| Notebook commenté et exécutable | Étape ultérieure, hors périmètre de l’étape 8 | Aucune validation à ce stade |
| Documentation et instructions de lancement | [README](../README.md), [démonstration](demo.md), scripts PowerShell | Commandes Compose et contrôle de disponibilité |
| Bonus Databricks si possible | Hors périmètre de l’étape 8 | Aucune validation à ce stade |

## Protocole de comparaison

Les entiers, identifiants et périodes doivent correspondre exactement. Les valeurs numériques issues des neuf requêtes et des tables ML sont comparées aux journaux antérieurs avec une tolérance absolue de `10⁻⁸` pour les doubles. L’identifiant du snapshot est propre à l’essai car Bronze contient de nouveaux horodatages d’ingestion. Le contrat HTTP vérifie la silhouette arrondie à quatre décimales avec une tolérance absolue de `0,00005`. Le test de redémarrage brutal vise une interruption **entre deux micro-lots commis** et mesure la reprise sur les mêmes volumes.

[Registre des contrôles et mesures de l’étape 8](resultats-etape-8.jsonl) · [Mesures de performance](performances.md)

## Preuves de l’essai repris

| Contrôle | Résultat et preuve |
| --- | --- |
| Ingestion et reprise | Cinq lots de 36 lignes. Même identifiant de requête sur trois exécutions. Arrêt contrôlé après deux lots, SIGKILL confirmé par le code 137 après le troisième, puis reprise. [Contrôle du Parquet](e2e/smartenergy-ai-e2e-d1fb5188/bronze.log) |
| Bronze et Silver | 180 lignes et zéro doublon Bronze, 143 acceptées et 37 rejetées, dont 17 cellules vides et 20 erreurs Excel. [Sortie Medallion](e2e/smartenergy-ai-e2e-d1fb5188/medallion.log) |
| Gold et MLlib | Neuf requêtes comparées à l’étape 4. Modèle A à trois clusters, graine 23. Les deux tables ML comparées à l’étape 5 conservent 20 affectations uniques et des groupes de 6, 11 et 3. Les réexécutions Medallion et ML réutilisent leurs snapshots. [Réexécution Medallion](e2e/smartenergy-ai-e2e-d1fb5188/medallion-reprise.log) · [Réexécution ML](e2e/smartenergy-ai-e2e-d1fb5188/publication-reprise.log) |
| FastAPI | 15 routes déclarées et testées. Silhouette vérifiée à `0,8326`. Filtres invalides et entrées invalides du simulateur rejetés. Même suite repassée après redémarrage. [Suite HTTP](e2e/smartenergy-ai-e2e-d1fb5188/api-http.log) · [Suite après redémarrage](e2e/smartenergy-ai-e2e-d1fb5188/api-reprise.log) |
| Pannes contrôlées | Mode dégradé Streamlit pendant l’arrêt API. Modèle ou snapshot absent détecté par chaque contrôle FastAPI. [Indisponibilité backend](e2e/smartenergy-ai-e2e-d1fb5188/dashboard-indisponible.log) · [Modèle absent](e2e/smartenergy-ai-e2e-d1fb5188/model_unavailable.log) · [Snapshot absent](e2e/smartenergy-ai-e2e-d1fb5188/snapshot_unavailable.log) |
| Streamlit et Chromium | Sept pages testées avant et après redémarrage. Chromium vérifie le CSV téléchargé et la simulation à 100 %, signalée hors plage. [AppTest après redémarrage](e2e/smartenergy-ai-e2e-d1fb5188/dashboard-reprise.log) · [Test navigateur](e2e/smartenergy-ai-e2e-d1fb5188/playwright.log) · [Captures de l’essai](e2e/smartenergy-ai-e2e-d1fb5188/screenshots/) |

L’essai repris a terminé **23 contrôles sur 23**, avec **0 échec et 0 omission**. Le premier essai avait 6 réussites et 1 échec enregistré. Les autres phases de cet essai n’ont pas été lancées. Le hash SHA-256 du classeur original est identique avant et après. Les services du projet isolé sont arrêtés et leurs volumes conservés. [Registre des deux essais](resultats-etape-8.jsonl) · [Journal de l’arrêt isolé](e2e/smartenergy-ai-e2e-d1fb5188/stop.log)

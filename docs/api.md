# SmartEnergy AI — Backend FastAPI

## Architecture et configuration

FastAPI démarre une `SparkSession` PySpark 4.0.1 en `local[2]` dans le lifespan d’un seul worker Uvicorn. Le tas JVM du driver est fixé à 768 Mio. Un sémaphore limite le traitement à une requête Spark à la fois. Les actions DataFrame servent les tables Gold, les motifs de rejet Silver et les statistiques du Parquet Bronze. Le service charge le `PipelineModel` MLlib sauvegardé au démarrage et applique `transform` aux valeurs interactives. La version Spark, le snapshot Gold source, l’empreinte du classeur, les variables, la graine et les centroïdes font partie des contrôles de compatibilité.

L’API monte `medallion`, `ml_artifacts`, `parquet`, `checkpoints` et `data/prepared` en lecture seule. Les valeurs proposées pour une simulation ne sont pas écrites dans les tables. Les journaux enregistrent la méthode, le modèle de route, le statut et la durée. Les corps des requêtes et les valeurs proposées restent hors des journaux. Les erreurs publiques sont structurées et les échecs de validation ne recopient pas la charge utile brute.

| Variable | Effet |
| --- | --- |
| `SMARTENERGY_API_PORT` | Port hôte sur `127.0.0.1`, par défaut `8000`. Le port interne reste `8000` |
| `SMARTENERGY_GOLD_SNAPSHOT` | Empreinte du snapshot Gold dans le volume `medallion` |
| `SMARTENERGY_ML_SNAPSHOT` | Empreinte du snapshot contenant le pipeline et les tables ML |
| `SMARTENERGY_SPARK_WAIT_SECONDS` | Durée maximale de mise en file derrière une action Spark, 15 s par défaut |

Les valeurs Compose par défaut sélectionnent les snapshots validés des étapes 4 et 5. Utiliser le projet Compose qui détient ces volumes. Les changements d’artefacts nécessitent un redémarrage de l’API pour charger la nouvelle paire. En cas d’artefact indisponible ou incompatible au démarrage, `/health` répond et `/ready` signale le mode dégradé avec un statut 503. Le healthcheck Docker utilise `/ready`.

## Routes

| Méthode et route | Réponse et filtres |
| --- | --- |
| `GET /health` | Présence du serveur HTTP |
| `GET /ready` | Disponibilité de Spark, des données et du modèle |
| `GET /api/v1/overview` | Effectifs, qualité, silhouette et provenance avec périodes et empreintes |
| `GET /api/v1/energy/consumption` | Série nationale en millions de kWh et variations. Filtre `period` |
| `GET /api/v1/dams` | Identifiants et noms des quatre barrages |
| `GET /api/v1/dams/history` | Taux, variations successives et écarts. Filtres `dam_id`, `period` |
| `GET /api/v1/dams/ranking` | Rang par période. Filtre `period` |
| `GET /api/v1/dams/deviations` | Taux observé, référence et écart en points. Filtres `dam_id`, `period` |
| `GET /api/v1/quality` | Totaux, ventilation par période et rubrique et motifs de rejet |
| `GET /api/v1/streaming/status` | État courant et historique des lots commis |
| `GET /api/v1/ml/metrics` | Configuration, graine, silhouette interne et coût d’entraînement |
| `GET /api/v1/ml/clusters` | Centroïdes, effectifs et interprétation |
| `GET /api/v1/ml/assignments` | Affectations historiques. Filtres `dam_id`, `period` |
| `GET /api/v1/ml/experiments` | Comparatif et essais détaillés sans répéter leurs affectations. Filtres `configuration`, `k` |
| `POST /api/v1/ml/classify` | Affectation exploratoire d’un nombre JSON fini `fill_pct` entre 0 et 100 |

Les filtres sont facultatifs et validés contre la publication chargée. Utiliser `r46` à `r49` et les périodes `2015/16` à `2019/20`. Une variation sans période précédente est encodée en `null`. `/docs` sert Swagger et `/openapi.json` sert la spécification. Une erreur d’entrée renvoie 422, et un moteur trop occupé ou un artefact indisponible renvoie 503.

Le statut courant du streaming repose sur un signal persistant écrit par le service Spark. Une indication d’arrêt contrôlé donne `stopped`. Un signal actif trop ancien ou absent donne `unknown`. Les statistiques historiques associent les commits Spark aux fichiers effectivement présents dans Bronze. Elles exposent l’effectif et l’heure d’ingestion de chaque lot. La durée d’exécution des triggers historiques n’est pas stockée dans ces checkpoints et reste consultable dans les journaux Spark de l’étape 3.

## Exemples PowerShell

```powershell
$base = 'http://127.0.0.1:8000'
Invoke-RestMethod "$base/api/v1/overview"
Invoke-RestMethod "$base/api/v1/dams/history?dam_id=r47&period=2019%2F20"
Invoke-RestMethod "$base/api/v1/ml/experiments?configuration=A&k=3"
Invoke-RestMethod "$base/api/v1/ml/classify" -Method Post -ContentType 'application/json' `
  -Body (@{ fill_pct = 19.2833333333 } | ConvertTo-Json)
```

## Vérification Docker

```powershell
$projet = 'smartenergy-ai-test-c742859b'
docker compose -p $projet build api spark
docker compose -p $projet up -d --wait --wait-timeout 150 api
docker compose -p $projet exec -T api python -m app.api.test_http
docker compose -p $projet restart api
```

Pour tester un snapshot absent dans un conteneur de contrôle sans modifier les volumes, lancer `docker compose run --rm -d --no-deps --name` avec un nom neuf et surcharger `SMARTENERGY_GOLD_SNAPSHOT` ou `SMARTENERGY_ML_SNAPSHOT` avec une empreinte inexistante. Exécuter ensuite `docker exec` sur ce conteneur avec `python -m app.api.test_http --unavailable snapshot_unavailable` ou `--unavailable model_unavailable`, puis arrêter ce conteneur de contrôle.

La plage historique des taux est de 12 à 82,5 %. Une entrée hors de cette plage mais comprise entre 0 et 100 peut être affectée par le pipeline et reçoit un indicateur explicite. Le modèle décrit les 20 observations de quatre barrages sur cinq périodes. La silhouette renseigne sur l’ajustement interne. Les groupes et recommandations restent descriptifs et indicatifs. Le port est limité à l’interface de boucle locale pour cette démonstration académique.

## Réponses JSON observées

Première observation de `GET /api/v1/energy/consumption`.

```json
{
  "period": "2015/16",
  "period_order": 1,
  "consumption_million_kwh": 30004.102,
  "previous_million_kwh": null,
  "change_million_kwh": null,
  "change_pct": null
}
```

Réponse de `POST /api/v1/ml/classify` pour `{"fill_pct": 100}`.

```json
{
  "fill_pct": 100.0,
  "cluster_id": 2,
  "cluster_order": 3,
  "cluster_name": "Remplissage haut",
  "centroid_fill_pct": 77.9,
  "observed_min_pct": 12.0,
  "observed_max_pct": 82.5,
  "outside_observed_range": true,
  "scope": "exploratory_assignment",
  "interpretation": "Affectation exploratoire fondée sur les taux observés. Elle ne constitue ni une prévision ni une classe officielle de risque hydrique."
}
```

## Résultats de la validation Docker

| Contrôle | Résultat observé |
| --- | --- |
| HTTP, schémas Pydantic et OpenAPI | Suite passée avant et après redémarrage. Swagger disponible et 15 routes déclarées |
| Qualité et consommation | 180 observations, 143 acceptées, 17 vides et 20 erreurs Excel. Cinq périodes de consommation |
| Barrages et MLlib | Quatre barrages, 20 affectations uniques, groupes de 6, 11 et 3, silhouette 0,8325546137 et 108 essais |
| Filtres et simulation | Filtres valides, réponses 422 pour filtres ou taux invalides, affectation exacte des trois centroïdes. Les valeurs 0 et 100 sont signalées hors de la plage observée. Les bornes historiques 12 et 82,5 restent dans la plage |
| Streaming | `active` puis `stopped`, avec 5 micro-lots de 36 lignes et 180 lignes Parquet dans les deux cas |
| Artefacts absents | `/health` 200 et `/ready` 503. Les routes analytiques renvoient respectivement `model_unavailable` et `snapshot_unavailable` |
| Intégrité de la source | Même empreinte SHA-256 avant et après le scénario |

Le démarrage a pris **16,52 s** jusqu’au healthcheck positif et le redémarrage **17,08 s**. Les cinq classifications à chaud ont eu des médianes de **434,18 ms** avant redémarrage et **399,89 ms** après. Un relevé ponctuel `docker stats` après les tests a indiqué **941,9 Mio** et **26,32 % CPU**, avec **une seule JVM** dans le conteneur API. Ces mesures locales décrivent ce test séquentiel sur le poste. [Preuves et exemples HTTP complets](resultats-etape-6.jsonl)

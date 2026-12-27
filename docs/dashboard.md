# SmartEnergy AI — Dashboard décisionnel

## Architecture

Streamlit 1.45.1 et Plotly 6.1.2 s’exécutent dans un conteneur Python 3.11.14. Le client HTTP dans `app/dashboard/api_client.py` utilise les routes FastAPI du réseau Compose. Les calculs analytiques et le pipeline MLlib restent côté backend. Le service Streamlit ne monte aucun volume de données ou de modèle. Les requêtes de lecture historiques réussies sont mises en cache pendant deux minutes. Le contrôle de disponibilité, l’état du streaming et les simulations sont interrogés directement. Le bouton « Actualiser les données » invalide le cache historique.

| Variable | Valeur par défaut et rôle |
| --- | --- |
| `SMARTENERGY_DASHBOARD_PORT` | `8501`, port HTTP publié sur la boucle locale Windows |
| `SMARTENERGY_API_URL` | `http://api:8000`, adresse FastAPI sur le réseau Compose |
| `SMARTENERGY_API_TIMEOUT_SECONDS` | `8` secondes par requête HTTP |

Le healthcheck Docker vérifie le service Streamlit sur `/_stcore/health`. La barre latérale affiche séparément la disponibilité des données, de Spark et du modèle via `/ready`. Si le backend est arrêté, l’interface conserve sa navigation et affiche un message plutôt que de présenter des chiffres en cache comme disponibles.

## Pages et endpoints

Les chemins ci-dessous sont relatifs à `/api/v1`, sauf `/ready`.

| Page | Fonctionnement | Endpoints |
| --- | --- | --- |
| Vue d’ensemble | KPI, maximum électrique, plus faible taux historique, source et couverture | `/ready`, `/overview`, `/ml/metrics`, `/energy/consumption`, `/dams/history` |
| Analyse énergétique | Courbe, variations, filtres et export CSV des lignes visibles | `/energy/consumption` |
| Ressources hydriques | Séries par barrage, classement par période, références, écarts en points et alertes illustratives | `/dams`, `/dams/history`, `/dams/ranking` |
| Intelligence artificielle | Résultats, profils, carte d’affectations, comparatif et simulateur | `/ml/metrics`, `/ml/clusters`, `/ml/assignments`, `/ml/experiments`, `POST /ml/classify` |
| Qualité des données | Comptages, qualité par période et rubrique, motifs et couches Medallion | `/quality` |
| Monitoring Big Data | État du streaming, lots commis, horodatages, disponibilité et checkpointing | `/ready`, `/streaming/status` |
| À propos du projet | Périmètre, licence, méthode et équipe | `/overview` |

Les filtres énergie et hydriques s’appliquent aux observations retournées par l’API. Les rangs et les variations restent calculés sur les séries de référence complètes du backend. Le CSV est encodé en UTF-8 avec BOM et utilise le séparateur `;`. Les seuils de remplissage sont illustratifs et les taux affichés sont historiques. Le simulateur retourne une affectation exploratoire, avec avertissement hors de la plage historique observée. Le monitoring expose les effectifs et les horodatages fournis par l’API.

## Lancement et vérification sous PowerShell

```powershell
$projet = 'smartenergy-ai-test-c742859b'
docker compose -p $projet up -d --build --wait --wait-timeout 160 dashboard
Invoke-WebRequest 'http://127.0.0.1:8501/_stcore/health'
docker compose -p $projet exec -T dashboard python test_app.py
```

Le projet Compose doit être celui qui héberge les snapshots validés. Pour changer le port hôte, régler par exemple `$env:SMARTENERGY_DASHBOARD_PORT = '8502'` puis recréer le service `dashboard`. Ouvrir [le dashboard](http://127.0.0.1:8501) avec le port retenu.

Pour tester le mode dégradé, arrêter temporairement le seul service `api`, lancer `docker compose -p $projet exec -T dashboard python test_app.py --unavailable`, puis relancer `docker compose -p $projet up -d --wait api` et le test nominal.

## Résultats AppTest

Les sept pages ont été chargées dans le conteneur avant et après le redémarrage de FastAPI. Les KPI ont été vérifiés avec les réponses réelles, notamment 180 observations, 79,4 % de qualité à l’affichage, quatre barrages, cinq périodes et une silhouette de 0,8326. Le test de filtre a comparé le CSV de la période 2019/20 à la consommation officielle de cette période et le taux hydrique filtré à la réponse FastAPI. Le simulateur a affecté 100 % avec le modèle sauvegardé et affiché l’avertissement hors plage. En mode dégradé, Streamlit a affiché le message d’indisponibilité sans KPI ni graphiques historiques. Le classeur original a conservé son SHA-256. Un relevé ponctuel a observé 49,95 Mio pour le conteneur Streamlit. [Journal AppTest et vérification SHA-256](resultats-etape-7-apptest.jsonl)

## Captures Chromium

| Vue | Capture réelle |
| --- | --- |
| Vue d’ensemble | [01 — Vue d’ensemble](screenshots/01-vue-ensemble.png) |
| Analyse énergétique | [02 — Analyse énergétique](screenshots/02-analyse-energetique.png) |
| Ressources hydriques | [03 — Ressources hydriques](screenshots/03-ressources-hydriques.png) |
| Intelligence artificielle | [04 — Simulation à 100 %](screenshots/04-intelligence-artificielle.png) |
| Qualité des données | [05 — Qualité des données](screenshots/05-qualite-donnees.png) |
| Monitoring Big Data | [06 — Monitoring](screenshots/06-monitoring.png) |
| À propos | [07 — À propos du projet](screenshots/07-a-propos.png) |
| Mobile | [08 — Vue d’ensemble à 390 px](screenshots/08-mobile-390px.png) |

Le test Playwright utilise Chromium Headless Shell sous Windows et la pile applicative sous Docker. Les sept pages ont été chargées à 1 440 px et à 390 px, avec contrôle du débordement horizontal du panneau principal sur mobile. Les graphiques Plotly, le téléchargement du CSV de cinq périodes et le résultat hors plage du simulateur à 100 % sont vérifiés dans le navigateur. [Journal Playwright](resultats-etape-7-playwright.jsonl)

```powershell
$pw = Join-Path ([IO.Path]::GetTempPath()) 'smartenergy-playwright-1-52'
$env:PLAYWRIGHT_BROWSERS_PATH = Join-Path $pw 'browsers'
$env:NODE_PATH = Join-Path $pw 'node_modules'
npm.cmd install --prefix $pw --no-audit --no-fund playwright@1.52.0
node (Join-Path $pw 'node_modules/playwright/cli.js') install chromium --only-shell
$env:DASHBOARD_URL = 'http://127.0.0.1:8501'
$env:SCREENSHOT_DIR = Join-Path (Get-Location).Path 'docs/screenshots'
node .\scripts\test-dashboard-browser.cjs
```

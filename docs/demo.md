# SmartEnergy AI — Démonstration devant le jury

## Préparer le poste

Ouvrir Docker Desktop et attendre que `docker info --format '{{.OSType}}'` renvoie `linux`. Utiliser PowerShell à la racine du projet. Les scripts pointent par défaut sur le projet Compose `smartenergy-ai-test-c742859b`, qui contient les snapshots validés des étapes 3 à 7. Ils utilisent les volumes existants et les images locales. L’option `-Build` reconstruit les images si nécessaire, sans lancer l’entraînement.

```powershell
pwsh -NoProfile -File .\scripts\start-demo.ps1 -Streaming
pwsh -NoProfile -File .\scripts\check-health.ps1
```

Ouvrir [Streamlit](http://127.0.0.1:8501), [Swagger](http://127.0.0.1:8000/docs) et la [fiche officielle](https://data.gov.ma/data/fr/dataset/indicateurs-sectoriels-energie-et-eau-2010-2020). L’option `-Streaming` redémarre la requête sur le checkpoint conservé. Les cinq fichiers déjà traités restent dans l’historique. Cette démonstration privilégie une reprise fiable du jeu validé. L’exécution isolée `run-e2e.ps1` sert à refaire un rejeu complet depuis des volumes neufs.

## Déroulé de 6 minutes

| Temps | Écran et action | Message à donner |
| --- | --- | --- |
| 0:00–0:45 | Vue d’ensemble, puis fiche data.gov.ma | Suivre la consommation électrique et comparer les situations historiques de remplissage. Expliquer les cinq périodes et la moyenne de référence 2010–2015. |
| 0:45–1:25 | `check-health.ps1`, puis Monitoring | Identifier les conteneurs. Montrer les cinq lots chronologiques de 36 lignes et le checkpoint qui permet la reprise. |
| 1:25–2:15 | Analyse énergétique, puis lien vers `queries.sql` | Montrer le maximum en 2016/17 et une variation entre périodes. Exporter un CSV après avoir filtré la série. |
| 2:15–3:10 | Ressources hydriques | Comparer les quatre barrages, sélectionner 2019/20 et expliquer la différence entre taux observé et écart à la référence. |
| 3:10–4:10 | Intelligence artificielle | Expliquer A, `k=3`, graine 23, les effectifs 6/11/3 et la silhouette interne. Montrer la matrice barrage–période et les résultats de stabilité. |
| 4:10–5:05 | Simulateur Streamlit ou commandes REST ci-dessous | Tester 15 %, 50 % et 80 %. Relier chaque affectation à son centroïde et présenter le suivi comme indicatif. |
| 5:05–6:00 | Qualité puis Monitoring | Montrer 143 acceptées, 17 cellules vides et 20 erreurs Excel. Conclure sur la couverture historique, le petit échantillon et les seuils illustratifs. |

Pour conclure, proposer d’examiner en priorité les relevés historiques d’Al Massira et de Bine El Ouidane quand leur taux observé et leur écart historique sont bas. Préciser qu’une décision actuelle demanderait des relevés récents et un contexte sur les apports, les usages et les capacités des retenues.

```powershell
$projet = 'smartenergy-ai-test-c742859b'
docker compose -p $projet ps -a
docker compose -p $projet logs --no-color spark | Select-String 'event.*micro_batch'
Invoke-RestMethod 'http://127.0.0.1:8000/api/v1/streaming/status' | ConvertTo-Json -Depth 8
Invoke-RestMethod 'http://127.0.0.1:8000/api/v1/ml/metrics'
15, 50, 80 | ForEach-Object {
    Invoke-RestMethod 'http://127.0.0.1:8000/api/v1/ml/classify' -Method Post -ContentType 'application/json' `
      -Body (@{fill_pct = $_} | ConvertTo-Json -Compress) |
      Select-Object fill_pct, cluster_name, centroid_fill_pct
}
```

Après une recréation du conteneur, les anciens journaux stdout peuvent ne plus être attachés au conteneur actif. L’endpoint Monitoring relit les commits et le Parquet persistés. L’état courant et l’historique du rejeu restent distincts.

Lors de la répétition sur les artefacts validés, les taux de 15 %, 50 % et 80 % ont donné respectivement les groupes bas, intermédiaire et haut, avec des centroïdes de 19,28 %, 49,15 % et 77,90 %. [Réponses JSON de la répétition](evidence-demo-etape-8/simulations.json) · [Journal des scripts PowerShell](evidence-demo-etape-8/scripts-demo.log)

## Secours et fin de séance

1. Si la page Streamlit est indisponible mais que FastAPI répond, utiliser [Swagger](http://127.0.0.1:8000/docs), le simulateur REST ci-dessus et les [captures des sept pages](dashboard.md#captures-chromium).
2. Si FastAPI ou Docker ne répond pas, ouvrir les [preuves d’exécution API](resultats-etape-6.jsonl), [les preuves Streamlit](resultats-etape-7-apptest.jsonl) et les captures, en les présentant comme résultats d’une exécution enregistrée.
3. Pour relancer les services sans toucher aux volumes, exécuter les deux commandes suivantes. Adapter les ports avec `SMARTENERGY_API_PORT` et `SMARTENERGY_DASHBOARD_PORT` si une autre application occupe les ports par défaut.

```powershell
pwsh -NoProfile -File .\scripts\stop-demo.ps1
pwsh -NoProfile -File .\scripts\start-demo.ps1
```

Après la soutenance, `pwsh -NoProfile -File .\scripts\collect-evidence.ps1` relève les réponses et journaux courants. `pwsh -NoProfile -File .\scripts\stop-demo.ps1` arrête les services en conservant les volumes.

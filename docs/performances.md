# SmartEnergy AI — Mesures de performance

L’exécution instrumentée se déroule sur Windows et Docker Desktop Linux, avec Spark `local[2]`. Les mesures portent sur les 180 observations officielles et sur les 20 observations barrage–période retenues pour MLlib. Les résultats décrivent cette charge locale, sans extrapolation à un volume de production.

| Mesure | Méthode |
| --- | --- |
| Préparation, démarrages, Silver/Gold et publication | Chronomètre PowerShell, incluant les vérifications ou l’attente du healthcheck indiquées par la phase |
| Micro-lots | Durée Spark `triggerExecution` pour chaque lot et chronomètre mural incluant les deux reprises |
| Entraînement | Chronomètre autour de `Pipeline.fit` après chargement et validation du Gold, hors publication du modèle |
| HTTP | Première suite HTTP réelle après démarrage et cinq appels séquentiels par route sur les services déjà sollicités |
| CPU et RAM | Instantané Docker pour API/dashboard et échantillonnage périodique des conteneurs actifs de l’environnement de test |
| Images et volumes | Octets déclarés par Docker pour chaque image et taille en Kio des chemins persistés relevée par `du -sk` |

Le démarrage « à froid » désigne un nouveau processus sur des images locales. L’exécution ne purge ni le cache du moteur Docker ni celui du système. Le rejeu de Medallion démarre une JVM neuve mais bénéficie des volumes déjà publiés. Les coûts de chargement du premier appel HTTP ne sont donc pas assimilables à des latences sous trafic concurrent. [Mesures brutes](resultats-etape-8.jsonl)

## Traitements amont mesurés

Le projet `smartenergy-ai-e2e-d1fb5188` a utilisé le moteur Linux Docker 29.10.1, avec 8 processeurs logiques et 7,66 Gio alloués. Les traitements amont ont été effectués avant l’interruption de la session. Les tests HTTP et UI reprennent sur les mêmes volumes après redémarrage de Docker Desktop.

| Opération | Durée observée |
| --- | ---: |
| Préparation locale du XLSX | 0,37 s |
| Ingestion des cinq lots, avec les deux reprises et contrôle final | 91,23 s |
| Déclenchements Spark des lots 0 à 4 | 9 543, 2 229, 6 624, 5 038 et 1 260 ms |
| Spark SQL, contrôles et publication Silver/Gold | 88,51 s |
| Réexécution Medallion avec snapshot existant | 60,44 s |
| Grille MLlib complète | 165,90 s |
| Ajustement du pipeline retenu A, `k=3`, graine `23` | 4,82 s |
| Publication ML avec rechargement et comparaison | 48,36 s |
| FastAPI prêt après démarrage | 36,31 s |
| Streamlit prêt avec FastAPI déjà disponible | 6,41 s |
| Redémarrage FastAPI, disponibilité et suite HTTP complète | 68,47 s |
| Redémarrage Streamlit, disponibilité et AppTest complet | 30,32 s |

## Latences HTTP locales

Le premier appel réussi est mesuré dans la suite lancée après démarrage. À chaud, cinq appels séquentiels par route sont chronométrés depuis PowerShell sur la boucle locale. La première classification réussie n’a pas été isolée par le premier test. Les valeurs sont en millisecondes.

| Route | Premier appel | Min. à chaud | Médiane à chaud | Max. à chaud |
| --- | ---: | ---: | ---: | ---: |
| `overview` | 1 061,52 | 400,04 | 573,35 | 717,64 |
| `energy/consumption` | 589,63 | 129,84 | 153,95 | 202,23 |
| `dams/history` | 857,17 | 111,45 | 133,88 | 167,95 |
| `quality` | 2 407,29 | 477,29 | 582,29 | 974,42 |
| `ml/classify` | — | 510,83 | 555,42 | 910,80 |

## CPU, RAM et stockage

Les maxima ci-dessous sont les plus hauts **échantillons observés**, à environ cinq secondes d’intervalle. Docker rapporte l’activité sur plusieurs processeurs, ce qui permet un CPU supérieur à 100 %. Les conteneurs transitoires d’un même service sont regroupés.

| Service | Échantillons | CPU max. | RAM max. |
| --- | ---: | ---: | ---: |
| Spark Streaming | 16 | 665,03 % | 490,70 Mio |
| Spark vérification par lot | 5 | 493,23 % | 517,30 Mio |
| Medallion | 26 | 545,80 % | 1 323,01 Mio |
| MLlib | 49 | 512,53 % | 1 203,20 Mio |
| FastAPI nominal | 58 | 591,68 % | 1 070,08 Mio |
| Streamlit | 50 | 108,96 % | 180,50 Mio |

Le relevé ponctuel après les appels à chaud indiquait **1 002 Mio et 41,00 % CPU** pour FastAPI, ainsi que **118 Mio et 0,01 % CPU** pour Streamlit. [Échantillons Docker](e2e/smartenergy-ai-e2e-d1fb5188/resources.jsonl)

| Image | Taille déclarée en octets |
| --- | ---: |
| Spark | 1 411 811 257 |
| FastAPI | 1 433 372 593 |
| Streamlit | 1 036 638 032 |

Les volumes occupaient **112 Kio** pour le Parquet Bronze, **232 Kio** pour Medallion, **464 Kio** pour ML et ses expériences, **156 Kio** pour les checkpoints et **64 Kio** pour les fichiers d’entrée. Les tailles d’images incluent leurs couches partagées. [Mesures détaillées](resultats-etape-8.jsonl)

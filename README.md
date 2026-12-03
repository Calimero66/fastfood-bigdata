# FastFood.ma — Écosystème Big Data 2

Projet EMSI d’analyse de commandes fictives à Casablanca, Rabat, Marrakech et Tanger. Le traitement batch calcule les ventes historiques et analyse les relations entre clients et restaurants. Le traitement en flux produit des indicateurs par ville à partir des événements Kafka.

```text
Batch : producer.py → historique JSONL dans MinIO → Spark RDD et SQL → Parquet → GraphFrames
Flux  : producer.py → Kafka (orders, 3 partitions) → Spark Structured Streaming → MinIO
```

## Démarrage

Prérequis : Git, Python 3, Docker Desktop en mode conteneurs Linux et Docker Compose v2. Le premier démarrage télécharge les images et les dépendances. Chaque worker Spark dispose de 2 cœurs et de 2 Gio dans la configuration du projet.

Dans PowerShell, cloner le dépôt et entrer dans son dossier :

```powershell
git clone https://github.com/Calimero66/fastfood-bigdata.git
cd fastfood-bigdata
```

Sur un dépôt déjà téléchargé, ouvrir directement PowerShell dans son dossier. Démarrer Docker Desktop, puis générer les données et lancer les services :

```powershell
python producer.py --mode file --n 50000 --seed 42
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

Le générateur crée `data/orders_history.jsonl` et `data/restaurants.json` (200 restaurants). Les services d’initialisation créent le topic `orders` à trois partitions et le bucket `lake`, puis copient les fichiers dans MinIO. Un état `Exited (0)` pour ces deux services indique que leur tâche est terminée.

| Interface | Adresse et accès |
| --- | --- |
| JupyterLab | [Port 8888](http://127.0.0.1:8888/lab), jeton local `fastfood-local` |
| Spark Master | [Port 8080](http://127.0.0.1:8080) |
| Spark Jobs et Stages | [Port 4040](http://127.0.0.1:4040/jobs/), pendant l’exécution d’une application |
| Console MinIO | [Port 9001](http://127.0.0.1:9001), identifiant local `fastfoodadmin`, mot de passe `fastfood-local-storage` |

## Jalon 1 — infrastructure, batch et graphes

### Partie 1 — Cluster Spark et Kafka

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic orders
docker compose exec -T jupyter python3 notebooks/01_cluster.py
```

Vérifier les trois partitions Kafka, le bucket `lake`, les deux workers `ALIVE` et le comptage Spark de 100 lignes. Le driver PySpark s’exécute dans Jupyter. Le Master alloue des ressources et les executors exécutent les tâches sur les workers. Kafka fonctionne en mode KRaft.

### Partie 2 — Traitement batch avec les RDD

Dans [JupyterLab](http://127.0.0.1:8888/lab), saisir le jeton local si demandé. Dans l’explorateur de fichiers, ouvrir le dossier `notebooks`, puis [02_batch_rdd.ipynb](notebooks/02_batch_rdd.ipynb). Choisir le noyau **Python 3 (ipykernel)** et **Kernel → Restart Kernel and Run All Cells**. Le notebook charge l’historique depuis MinIO avec `sc.textFile()`, filtre les événements livrés et affiche le chiffre d’affaires et le panier moyen par ville, le top 5 des restaurants et le lineage RDD.

Avec la graine 42, la sortie contient **50 000 événements historiques**. Les totaux attendus dans les parties 2 et 3 sont les suivants.

| Ville | Événements livrés | Chiffre d’affaires (MAD) |
| --- | ---: | ---: |
| Casablanca | 4 067 | 560 312,88 |
| Marrakech | 3 925 | 540 744,62 |
| Rabat | 3 925 | 533 490,79 |
| Tanger | 3 839 | 529 731,62 |

Avant de fermer le noyau, ouvrir Spark Jobs et examiner le DAG et les stages de l’action `collect()`. Le `reduceByKey()` provoque un shuffle. Choisir ensuite **Kernel → Shut Down Kernel** pour libérer les ressources du cluster avant de lancer la partie 3. Si une application reste en `WAITING`, vérifier dans Spark Master si un autre noyau occupe les quatre cœurs.

### Partie 3 — Spark SQL et DataFrames

```powershell
docker compose exec -T jupyter python3 notebooks/03_spark_sql.py
```

Comparer le chiffre d’affaires avec les RDD, examiner la jointure au référentiel et le résultat d’`explain(True)`, puis comparer la classification des distances par UDF Python et par expression Spark. Le résultat enrichi est écrit en Parquet, partitionné par ville. Pour capturer le DAG avant l’arrêt du script, ouvrir un nouveau notebook Jupyter et exécuter `%run -n /workspace/notebooks/03_spark_sql.py`, puis `spark = session("FastFood.ma - Spark SQL")` et `main(spark)` dans des cellules séparées. Consulter Spark Jobs avant de fermer le noyau.

### Partie 4 — GraphFrames

```powershell
docker compose exec -T jupyter python3 notebooks/04_graphframes.py
```

Le graphe relie les clients aux restaurants à partir des commandes livrées dans le Parquet historique. Observer les degrés, le top 10 PageRank, les composantes connexes, les motifs, les recommandations et la comparaison entre `aggregateMessages` et `groupBy`. Le calcul des composantes appelle GraphFrames avec le moteur GraphX pour limiter la mémoire utilisée par le driver local.

Exécuter la partie 3 avant cette commande. Avec le même historique, vérifier **8 056 sommets**, **15 400 arêtes**, **une composante connexe** et **R-145** en tête du PageRank.

## Jalon 2 — streaming et reprise

### Partie 5 — Structured Streaming depuis Kafka

Dans un premier terminal, lancer le producteur. Les événements d’une même commande utilisent le même identifiant comme clé Kafka.

```powershell
docker compose exec jupyter python3 producer.py --mode kafka --rate 20
```

Dans un second terminal, lancer la lecture Spark :

```powershell
docker compose exec jupyter python3 notebooks/05_structured_streaming.py
```

Observer plusieurs micro-batches, les événements bruts, les comptes par ville et statut et le watermark de 10 minutes. Pour documenter un événement de 15 minutes de retard, relever son `event_time`, le watermark du batch qui le reçoit et le nombre de lignes écartées. Le watermark progresse selon les horodatages des événements traités.

### Partie 6 — Pipeline de production

Arrêter la partie 5 avec **Ctrl+C** avant de passer à la partie 6. Les deux scripts utilisent le même checkpoint Bronze. Laisser le producteur actif.

```powershell
docker compose exec jupyter python3 notebooks/06_production_pipeline.py
```

Spark déduplique par `order_id` et `status` avec `dropDuplicatesWithinWatermark`, enrichit les événements avec le référentiel et écrit Silver. Gold compte les commandes livrées ou annulées par ville sur des fenêtres fixes de 10 minutes. Seules les livraisons contribuent au chiffre d’affaires. Les fenêtres glissantes calculent le taux d’annulation et les fenêtres de session regroupent l’activité par livreur. Les fenêtres Gold finalisées apparaissent lorsque le watermark dépasse leur fin.

Pour reproduire la démo, laisser tourner le producteur et la partie 6 jusqu’à ce qu’une fenêtre Gold soit finalisée. Le watermark suit le temps des événements. Pour une fenêtre de 10 minutes, la première clôture peut prendre environ 10 à 20 minutes de génération continue sur un environnement neuf. Les chiffres et les horaires du flux dépendent de l’heure de lancement et de la durée de la démo.

Utiliser `--available-now` pour traiter les événements disponibles puis quitter. Cette option ne fait pas avancer le watermark en l’absence d’événements plus récents. Pour afficher la table Gold et son historique Delta, arrêter d’abord la partie 6 avec **Ctrl+C** dans le terminal Spark, puis arrêter le producteur dans l’autre terminal. Exécuter ensuite :

```powershell
docker compose exec -T jupyter python3 notebooks/06_production_pipeline.py --inspect
```

### Démontrer la reprise

1. Relever le nombre d’événements Silver et les derniers offsets enregistrés dans `checkpoints/silver_orders/offsets/`.
2. Arrêter la partie 6, laisser le producteur tourner **deux minutes**, puis relancer la partie 6 avec les mêmes checkpoints.
3. Comparer les comptes et les offsets et relever la sortie Kafka ci-dessous. Spark utilise ses checkpoints pour reprendre sa lecture. La commande Kafka peut ne montrer aucun offset validé par Spark. Conserver la sortie réelle et l’expliquer dans le rapport.

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --all-groups --describe
docker compose exec -T minio sh -c 'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls --recursive local/lake/'
```

## Contenu du bucket `lake`

| Chemin | Contenu |
| --- | --- |
| `bronze/history/orders_history.jsonl` | Historique des commandes, un événement JSON par ligne |
| `reference/restaurants.json` | Référentiel des restaurants |
| `bronze/orders_raw/` | Messages Kafka bruts, au format JSON Lines dans des fichiers `.txt` |
| `silver/orders_history/` | Historique enrichi en Parquet, partitionné par ville |
| `silver/orders_clean/` | Flux nettoyé en Parquet, partitionné par ville et date |
| `gold/kpi_city_10min/` | Table Delta des indicateurs et journal `_delta_log/` |
| `checkpoints/` | Offsets, commits et état des requêtes Spark |

Pour arrêter l’environnement en conservant les volumes de données :

```powershell
docker compose down
```

# FastFood.ma - Ecosysteme Big Data 2

Projet EMSI : analyse batch et streaming de commandes de livraison fictives avec Kafka, Spark et MinIO.

## Partie 1 - Infrastructure

Prerequisites: Docker Desktop running in Linux container mode and Docker Compose v2. The two Spark workers are configured for 2 cores and 2 GiB each. Allow sufficient memory for Docker and the other services.

From the project directory:

```powershell
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

The initialization containers create the `orders` topic (3 partitions) and the `lake` bucket automatically, then exit successfully.

| Interface | Local address |
| --- | --- |
| Spark Master | http://localhost:8080 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |
| JupyterLab | http://localhost:8888/?token=fastfood-local |
| MinIO console | http://localhost:9001 |
| Spark application UI (while running) | http://localhost:4040 |

MinIO local development credentials: `fastfoodadmin` / `fastfood-local-storage`. These credentials and the Jupyter token are for local coursework only. Do not expose the cluster to an external network.

### Verification

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic orders
docker compose exec jupyter python3 notebooks/01_cluster.py
```

Expected: the topic has 3 partitions, Spark Master UI lists 2 ALIVE workers, MinIO lists the `lake` bucket, and the distributed Spark test counts 100 rows.

### Why these services?

- Kafka is the event transport; KRaft manages broker metadata without ZooKeeper.
- Spark Master allocates cluster resources; the two workers host executors that carry out distributed computations.
- Jupyter hosts the driver and PySpark code. SparkContext connects the application to the cluster manager.
- MinIO is persistent object storage. Bronze, Silver and Gold layers will be populated during later parts.
- Docker Compose provides reproducible configuration, networking and named storage volumes.

To stop the environment without deleting data:

```powershell
docker compose down
```

The remaining parts will be implemented after the infrastructure has been verified.

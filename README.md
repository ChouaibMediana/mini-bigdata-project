# Mini Big Data Project

Cluster Docker local : **Hadoop HDFS**, **YARN**, **Hive**, **Oozie**, Spark et Airflow.

Utilisé avec le pipeline bancaire [`banking-transaction`](https://github.com/ChouaibMediana/banking-transaction).

## Démarrage

```powershell
cd C:\Users\Mediana\Desktop\mini-bigdata-project
docker compose up -d
```

| Service | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| YARN | http://localhost:8088 |
| Oozie | http://localhost:11000/oozie |
| Airflow | http://localhost:9996 (admin / admin) |
| Spark Master | http://localhost:8081 |

## Contenu

| Chemin | Rôle |
|---|---|
| `docker-compose.yml` | Services Hadoop, YARN, Hive, Oozie, Spark, Airflow |
| `hadoop/hadoop.env` | Config HDFS / YARN |
| `hadoop/hive.env` | Config Hive |
| `hadoop/start-oozie.sh` | Démarrage Oozie + ShareLib + déploiement workflow |
| `data/` | Fichiers source (`bank_transactions.txt`, `sales.csv`) |
| `airflow/dags/` | DAG Airflow sales |
| `spark/jobs/` | Jobs Spark |

## Lancer le workflow bancaire (Oozie)

```powershell
docker exec oozie bash /opt/banking-bigdata/scripts/run_oozie_workflow.sh
```

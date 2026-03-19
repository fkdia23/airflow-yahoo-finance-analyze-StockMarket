Analyse Yahoo Finance avec Airflow et Spark
=============================================

Bienvenue sur le projet **analyze_yahoo_finance** ! Ce projet est une pipeline de data engineering orchestrée avec Apache Airflow, utilisant Apache Spark pour le traitement des données boursières extraites de Yahoo Finance.

## Description du Projet

Ce projet automatise l'extraction, la transformation et l'analyse des données de marché boursier. Il utilise Airflow pour orchestrer les workflows et Spark pour traiter les grandes volumes de données financières stockées dans MinIO.

## Structure du Projet

![alt text](image.png)

- **dags/**: Contient les DAGs Airflow qui orchestrent la pipeline
  - `stock_market.py`: DAG principal pour le traitement des données de marché boursier
  
- **include/stock_market/**: Tâches et logique métier pour le traitement des données
  - `tasks.py`: Définition des tâches Spark et opérations ETL
  
- **spark/**: Conteneurs et scripts Spark
  - `master/`: Configuration du maître Spark
  - `worker/`: Configuration des workers Spark
  - `notebooks/stock_transform/`: Notebooks Jupyter avec la logique de transformation des données stocks
  
- **include/data/**: Données stockées dans MinIO
  - `minio/stock-market/`: Données brutes et transformées des stocks (ex: NVDA)
  
- **Dockerfile**: Image Docker Astronomer customisée pour l'environnement Airflow
- **docker-compose.override.yml**: Configuration Docker Compose pour le développement local
- **airflow_settings.yaml**: Configuration locale des connexions et variables Airflow
- **packages.txt**: Dépendances système (OS-level) requises
- **requirements.txt**: Dépendances Python nécessaires
- **plugins/**: Plugins Airflow customisés
- **tests/**: Tests unitaires pour les DAGs

## Démarrer le Projet Localement

### Prérequis

- Docker et Docker Compose installés
- Astronomer CLI installé
- Python 3.x

### Lancer Airflow en local

Démarrez Airflow sur votre machine locale avec la commande :

```bash
astro dev start
```

Cette commande crée cinq conteneurs Docker :

- **PostgreSQL**: Base de données de métadonnées Airflow
- **Scheduler**: Composant chargé de surveiller et déclencher les tâches
- **DAG Processor**: Composant responsable du parsing des DAGs
- **API Server**: Serveur API et interface Airflow
- **Triggerer**: Composant responsable du déclenchement des tâches asynchrones

L'interface Airflow sera accessible à `http://localhost:8080/` une fois tous les conteneurs lancés.

**Note**: Si les ports utilisés (8080, etc.) sont déjà occupés, vous devez soit arrêter les conteneurs existants, soit modifier les ports dans la configuration Docker.

### Arrêter l'environnement

```bash
astro dev stop
```

## Configuration

### MinIO (Stockage Objet)

Les données brutes et transformées sont stockées dans MinIO. Vérifiez les informations de connexion dans `airflow_settings.yaml`.

### Spark

La configuration Spark utilise une architecture maître-worker définie dans `spark/master/` et `spark/worker/`. Les images Docker sont générées automatiquement lors du démarrage.

## Pipeline de Traitement

La pipeline suit ce flux :

1. **Extraction**: Les données du marché boursier sont extraites de Yahoo Finance
2. **Stockage Brut**: Les données brutes sont sauvegardées dans MinIO
3. **Transformation**: Les données sont transformées avec Spark selon les règles métier
4. **Stockage Transformé**: Les données nettoyées et transformées sont stockées dans MinIO
5. **Analyse**: Les données sont prêtes pour l'analyse et la visualisation

![alt text](image-1.png)
## Variables et Connexions

Les variables Airflow et les connexions MinIO/Spark doivent être configurées dans `airflow_settings.yaml` avant le démarrage.

### Exemple de configuration

```yaml
connections:
  - conn_id: minio_conn
    conn_type: s3
    host: minio:9000
    extra: '{"aws_access_key_id": "minioadmin", "aws_secret_access_key": "minioadmin"}'
```

## Tests

Exécutez les tests avec :

```bash
pytest tests/
```

Les tests unitaires des DAGs sont situés dans `tests/dags/`.

## Déploiement en Production

Pour déployer le projet sur Astronomer :

```bash
astro deploy
```

Consultez la [documentation Astronomer](https://www.astronomer.io/docs/astro/deploy-code/) pour plus d'informations.

## Ressources Utiles

- [Documentation Apache Airflow](https://airflow.apache.org/docs/)
- [Documentation Apache Spark](https://spark.apache.org/docs/latest/)
- [Documentation Astronomer](https://www.astronomer.io/docs/)
- [Yahoo Finance API](https://finance.yahoo.com/)


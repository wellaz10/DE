@echo off
echo Stopping all containers...
docker-compose down

echo Cleaning up old volumes...
docker volume rm dockering_mongodb_data dockering_postgres_data dockering_warehouse_data

echo Creating required directories...
mkdir airflow\dags 2>nul
mkdir airflow\logs 2>nul
mkdir airflow\data 2>nul
mkdir airflow\data\financial_etl 2>nul
mkdir airflow\etl 2>nul

echo Starting containers...
docker-compose up -d

echo Waiting for services to be ready (30 seconds)...
timeout /t 30 /nobreak

echo Initializing Airflow...
docker-compose run --rm airflow-webserver airflow db init
docker-compose run --rm airflow-webserver airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com --password admin

echo Testing connections...
docker-compose run --rm airflow-webserver python /opt/airflow/test_connections.py

echo Done! You can now access:
echo - Airflow UI: http://localhost:8080 (admin/admin)
echo - MongoDB: localhost:27017
echo - Source PostgreSQL: localhost:5432
echo - Warehouse PostgreSQL: localhost:5433

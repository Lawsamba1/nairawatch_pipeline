# NairaWatch — FX Pipeline Capstone

NairaWatch is an end-to-end FX data pipeline that extracts Naira exchange rates, loads them into Postgres, transforms them with SQL, and orchestrates everything with Apache Airflow.

## Architecture
![Architecture](Nairawatch%20Architecture%20diagram.drawio.png)

## Project Structure
- `dags/` - Airflow DAGs for orchestration
- `scripts/` - Extract / Load Python scripts
- `schema.sql` - Database schema
- `analysis.sql` - Analytical queries
- `docker-compose.yml` - Postgres + Airflow services
- `Dockerfile` - Airflow image
- `requirement.txt` - Python dependencies

## How It Works
1. **Extract:** `scripts/extract.py` pulls FX rates from API
2. **Load:** Data is loaded into Postgres (raw layer)
3. **Transform:** SQL models clean and aggregate rates
4. **Orchestrate:** Airflow DAG runs the pipeline on schedule

## How To Run
```bash
docker compose up -d
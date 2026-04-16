# Weather Airflow Pipeline

An Apache Airflow project scaffold for a **Weather Data ETL Pipeline**.  
This repository provides a clean, modular project structure ready for future implementation.

---

## Description

This project defines an Airflow DAG that orchestrates a three-stage ETL workflow for weather data:

| Stage       | Description                                              |
|-------------|----------------------------------------------------------|
| **Extract** | Fetch raw weather data from an external API              |
| **Clean**   | Validate, deduplicate, and normalise the raw data        |
| **Analyze** | Compute aggregates and metrics; persist to analytics store |

> **Note:** This repository is a scaffold. Task bodies are intentionally empty — add your implementation when ready.

---

## Architecture

```
External Weather API
        │
        ▼
  ┌─────────────┐
  │   Extract   │  → data/raw/
  └──────┬──────┘
         │
         ▼
  ┌─────────────┐
  │    Clean    │  → data/processed/
  └──────┬──────┘
         │
         ▼
  ┌─────────────┐
  │   Analyze   │  → data/analytics/
  └─────────────┘
```

---

## Folder Structure

```
weather-airflow-pipeline/
│
├── dags/
│   ├── weather_dag.py       # Main DAG definition (extract → clean → analyze)
│   └── .airflowignore       # Patterns excluded from DAG scanning
│
├── data/
│   ├── raw/                 # Raw API output (populated by Extract task)
│   ├── processed/           # Cleaned data  (populated by Clean task)
│   └── analytics/           # Aggregated results (populated by Analyze task)
│
├── logs/                    # Airflow task logs (auto-generated)
├── plugins/                 # Custom Airflow plugins (add as needed)
│
├── config/
│   └── airflow.cfg          # Airflow configuration overrides (placeholder)
│
├── requirements.txt         # Python dependencies
├── docker-compose.yml       # Docker Compose services (webserver + scheduler)
├── Dockerfile               # Custom Airflow image with dependencies
├── .env.example             # Environment variable template (copy to .env; do NOT commit .env)
└── README.md
```

---

## How to Run Airflow

### Option 1 – Docker Compose (recommended)

```bash
# 1. Copy the environment template and fill in your values
cp .env.example .env

# 2. Build the custom Airflow image
docker compose build

# 3. Initialise the metadata database
docker compose run --rm airflow-init

# 4. Start the webserver and scheduler
docker compose up

# 5. Open the Airflow UI
#    http://localhost:8080  (credentials from AIRFLOW_ADMIN_USERNAME / AIRFLOW_ADMIN_PASSWORD in .env)
```

### Option 2 – Local virtual environment

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Initialise Airflow (sets AIRFLOW_HOME to current directory)
export AIRFLOW_HOME=$(pwd)
airflow db migrate

# 4. Create an admin user
airflow users create \
  --username "${AIRFLOW_ADMIN_USERNAME:-admin}" --password "${AIRFLOW_ADMIN_PASSWORD:-change_me}" \
  --firstname Air   --lastname Flow \
  --role Admin      --email admin@example.com

# 5. Start the webserver and scheduler (two separate terminals)
airflow webserver --port 8080
airflow scheduler
```

---

## Dependencies

| Package         | Purpose                          |
|-----------------|----------------------------------|
| apache-airflow  | Workflow orchestration           |
| pandas          | Data manipulation and cleaning   |
| requests        | HTTP calls to weather APIs       |
| duckdb          | Lightweight analytical database  |

Install all dependencies:

```bash
pip install -r requirements.txt
```

---

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/my-feature`)
3. Commit your changes (`git commit -m "Add my feature"`)
4. Push to the branch (`git push origin feature/my-feature`)
5. Open a Pull Request

---

## License

This project is open-source and available under the [MIT License](LICENSE).

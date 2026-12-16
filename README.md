# MediFlow | Healthcare Data Warehouse

![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white) ![dbt](https://img.shields.io/badge/dbt-FF694B?style=for-the-badge&logo=dbt&logoColor=white) ![Airflow](https://img.shields.io/badge/Apache_Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white) ![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white) ![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)

**A batch ELT pipeline for healthcare claims using Snowflake, dbt and Airflow.**

I worked on this project to learn how healthcare claims can be loaded into a warehouse and turned into useful reporting tables. I based it on Kayvan Shah’s MIT-licensed MediFlow project and use fictional data for the demo.

[Architecture](#architecture) · [Data model](#data-model) · [Orchestration](#orchestration) · [Analytics](#analytics) · [Setup](#setup) · [Limitations](#limitations)

## Business context
Raw claims files are not easy to report on directly. I split the pipeline into ingestion, staging, core models and marts so I can answer questions about claim payments, provider activity and repeat visits without rewriting the same joins every time.

## Architecture
```mermaid
flowchart TD
  C[Claims CSV] --> A[Claims ingestion DAG]
  P[Provider CSV] --> B[Provider ingestion DAG]
  M[Master Airflow DAG] -. triggers .-> A
  M -. triggers .-> B
  A --> R[Snowflake internal stage and RAW tables]
  B --> R
  R --> S[dbt staging views]
  S --> F[Core fact and dimension tables]
  F --> T[Analytics mart views]
  T --> Q[SQL analytics]
  F -. validation .-> V[dbt tests]
```
Airflow loads the CSV files using Snowflake PUT and COPY INTO. I run the transformations with dbt inside Snowflake, so there is no need for a separate Spark cluster. PostgreSQL is only used for Airflow metadata.

## Data model
```mermaid
erDiagram
  DIM_PATIENT ||--o{ FACT_CLAIM : logical_patient_key
  DIM_PROVIDER ||--o{ FACT_CLAIM : logical_provider_key
  DIM_PATIENT ||--o{ FACT_ADMISSION : logical_patient_key
  DIM_PROVIDER ||--o{ FACT_ADMISSION : logical_provider_key
  DIM_PATIENT { 
    string patient_id PK
    date dob
    string gender
    string zip3
  }
  DIM_PROVIDER {
    string provider_id PK
    string npi
    string specialty
    string state
  }
  FACT_CLAIM {
    string claim_id PK
    string patient_id FK
    string provider_id FK
    date service_date
    decimal allowed_amount
    decimal paid_amount
    string drg_code
  }
  FACT_ADMISSION {
    string admission_id PK
    string patient_id FK
    string provider_id FK
    date admit_date
    date discharge_date
    boolean readmitted_30d
  }
```
Keys represent intended logical relationships, not enforced database constraints. Patient demographics are null placeholders; the admission fact is a demonstration derived from claims.

| Layer | Models | Materialization |
|---|---|---|
| Staging | stg_claims, stg_patients, stg_providers | Views |
| Core | dim_patient, dim_provider, fact_claim, fact_admission | Tables |
| Marts | mart_cost_of_care, mart_provider_utilization, mart_readmission | Views |

```mermaid
flowchart LR
  RC[RAW.CLAIMS] --> SC[stg_claims]
  RP[RAW.PROVIDERS] --> SP[stg_providers]
  SC --> ST[stg_patients] --> DP[dim_patient]
  SP --> DR[dim_provider]
  SC --> FC[fact_claim]
  SC --> FA[fact_admission placeholder]
  FC --> MC[mart_cost_of_care]
  FC --> MU[mart_provider_utilization]
  DR --> MU
  FC --> MR[mart_readmission proxy]
```

## Orchestration
```mermaid
flowchart LR
  A[Daily master trigger] --> B[Claims ingestion] --> C[Provider ingestion] --> D[dbt staging] --> E[dbt core and marts] --> F[dbt test]
```
I set up the master DAG to wait for each child DAG before moving on. The child DAGs have no independent schedule, which avoids running them twice. Failed tasks get one retry after two minutes. dbt tests run after the models are built, so a failed test does not automatically hide the new tables.

## Analytics
| Mart | Grain | Measures |
|---|---|---|
| Cost of care | Patient, provider, service month | Total allowed and paid amounts |
| Provider utilization | Provider and specialty | Claim count, total allowed amount |
| Readmission proxy | Patient | Count of consecutive service dates within 30 days |

The readmission proxy is **not a clinical readmission rate**. It does not establish inpatient admission, discharge, or eligibility. Use it only to demonstrate window functions.

Example query (default dbt schema naming):
```sql
SELECT month, SUM(total_paid) AS paid_total
FROM MEDIFLOW.RAW_MARTS.MART_COST_OF_CARE
GROUP BY month ORDER BY month;
```
The five synthetic claims total 760.50 allowed and 645.25 paid; these are expected fixture totals, not measured warehouse results.

## Data quality
I added uniqueness and not-null checks for claim and provider IDs, plus a not-null check for allowed amounts. There is also a custom SQL test that flags paid amounts greater than allowed amounts. The latter is a simplified business assumption, not a universal claims rule. The seed reference table is optional and not used by current models.

## Repository layout
```text
├── airflow/          # DAGs, Docker Compose, dependencies, env template
├── dbt_project/      # Models, source definitions, tests, seed, profile
├── data/             # Synthetic CSV fixtures (not actual CMS records)
├── sql/              # Bootstrap and analytics examples
├── docs/             # Engineering trade-offs and roadmap
├── LICENSE
└── README.md
```

## Setup
To try this locally, use a development Snowflake account and Docker. Check dependency versions before running it. I have not tested this setup end to end.

1. Provision a Snowflake database and RAW schema using `sql/bootstrap.sql`. Configure a dedicated runtime role with required object creation and warehouse privileges; avoid ACCOUNTADMIN for daily runs.
2. Copy `airflow/.env.example` to `airflow/.env` and fill in credentials, a URL-safe random PostgreSQL password, an Airflow admin password, and a valid Fernet key (generate with `cryptography.fernet.Fernet.generate_key()`). Set the connection JSON consistently with the dbt credentials. Never commit the populated file.
3. From `airflow/`, run `docker compose up airflow-init` and wait for success, then `docker compose up -d postgres airflow-webserver airflow-scheduler`. Open `http://localhost:8080` and log in with the configured admin password.
4. Unpause the child DAGs and master DAG, then trigger the master once. Check COPY results and dbt logs. The master is scheduled daily; pause it after the demonstration to avoid costs.
5. Inspect the RAW tables and dbt-generated RAW_STG, RAW_CORE and RAW_MARTS schemas. Run the examples in `sql/analytics_examples.sql`.
6. Optionally run `dbt docs generate --profiles-dir .` from the dbt project directory in a configured environment. Stop containers and suspend or remove cloud resources when finished.

## Limitations
- Batch demo, not a production deployment; no runtime validation, benchmark or SLA is claimed.
- Direct COPY ingestion does not implement business-key upserts or guaranteed replay safety.
- No real admissions source, clinical validation, or HIPAA compliance claim.
- No actual CMS data included. The CSV fixtures are fabricated solely for demonstration.
- See [engineering notes](docs/engineering-notes.md) for incremental loading, reconciliation, security and publication improvements.

## Attribution and license
I based this project on [Kayvan Shah — MediFlow](https://github.com/KayvanShah1/mediflow), distributed under the [MIT license](LICENSE). Copyright and license notices are retained.

Reference dataset for further exploration: [CMS Medicare Claims Synthetic Public Use Files](https://www.cms.gov/data-research/statistics-trends-and-reports/medicare-claims-synthetic-public-use-files).

# GCP Environment Setup Guide — GCS Avro to BigQuery Pipeline

Complete step-by-step instructions to set up the GCP environment for running `GcsAvroToBigQueryPipeline`.

---

## Prerequisites

- Google Cloud SDK (`gcloud`) installed
- A GCP account (free tier is sufficient for testing)
- Java 8+ and Maven installed (already set up for this project)

### Install Google Cloud SDK (if not installed)
```bash
# Ubuntu/Debian
sudo apt-get install google-cloud-sdk

# Or download from https://cloud.google.com/sdk/docs/install
curl https://sdk.cloud.google.com | bash
exec -l $SHELL
```

---

## Step 1: Create a GCP Project

```bash
# Create a new project (choose a unique project ID)
gcloud projects create qi-etl-pipeline-demo --name="QI ETL Pipeline Demo"

# Set it as the active project
gcloud config set project qi-etl-pipeline-demo

# Verify
gcloud config get-value project
```

> If you already have a project, just set it:
> `gcloud config set project YOUR_EXISTING_PROJECT`

---

## Step 2: Enable Required APIs

```bash
# Enable all required APIs in one command
gcloud services enable \
  dataflow.googleapis.com \
  bigquery.googleapis.com \
  storage.googleapis.com \
  storage-api.googleapis.com \
  compute.googleapis.com

# Verify APIs are enabled
gcloud services list --enabled --filter="NAME:(dataflow OR bigquery OR storage OR compute)"
```

| API | Purpose |
|-----|---------|
| `dataflow.googleapis.com` | Run Beam pipelines on Dataflow |
| `bigquery.googleapis.com` | Write output to BigQuery tables |
| `storage.googleapis.com` | Read Avro files from GCS |
| `compute.googleapis.com` | Dataflow uses Compute Engine workers |

---

## Step 3: Set Up Authentication

```bash
# Authenticate your user account
gcloud auth login

# Set up Application Default Credentials (ADC)
# This is what Beam uses to authenticate when running locally
gcloud auth application-default login

# Verify authentication
gcloud auth list
```

---

## Step 4: Create a Service Account (recommended for production)

```bash
# Create service account
gcloud iam service-accounts create qi-etl-sa \
  --display-name="QI ETL Pipeline Service Account"

# Get the full service account email
SA_EMAIL="qi-etl-sa@$(gcloud config get-value project).iam.gserviceaccount.com"

# Grant required roles
gcloud projects add-iam-policy-binding $(gcloud config get-value project) \
  --member="serviceAccount:$SA_EMAIL" \
  --role="roles/dataflow.worker"

gcloud projects add-iam-policy-binding $(gcloud config get-value project) \
  --member="serviceAccount:$SA_EMAIL" \
  --role="roles/bigquery.dataEditor"

gcloud projects add-iam-policy-binding $(gcloud config get-value project) \
  --member="serviceAccount:$SA_EMAIL" \
  --role="roles/bigquery.jobUser"

gcloud projects add-iam-policy-binding $(gcloud config get-value project) \
  --member="serviceAccount:$SA_EMAIL" \
  --role="roles/storage.objectAdmin"

# Download key (for local development only — use Workload Identity in production)
gcloud iam service-accounts keys create key.json --iam-account=$SA_EMAIL

# Set the environment variable
export GOOGLE_APPLICATION_CREDENTIALS="$(pwd)/key.json"
```

### IAM Roles Summary

| Role | Purpose |
|------|---------|
| `roles/dataflow.worker` | Allows Dataflow workers to execute pipeline steps |
| `roles/bigquery.dataEditor` | Write/update data in BigQuery tables |
| `roles/bigquery.jobUser` | Submit BigQuery jobs (required for load/query) |
| `roles/storage.objectAdmin` | Read/write objects in GCS (input files + temp/staging) |

---

## Step 5: Create GCS Bucket

```bash
# Set variables (customize these)
PROJECT_ID=$(gcloud config get-value project)
REGION="us-central1"
BUCKET_NAME="${PROJECT_ID}-beam-data"

# Create bucket
gcloud storage buckets create "gs://${BUCKET_NAME}" \
  --location="${REGION}" \
  --uniform-bucket-level-access

# Create directory structure
gsutil cp /dev/null "gs://${BUCKET_NAME}/input/"
gsutil cp /dev/null "gs://${BUCKET_NAME}/temp/"
gsutil cp /dev/null "gs://${BUCKET_NAME}/staging/"

# Verify bucket
gcloud storage ls "gs://${BUCKET_NAME}/"
```

---

## Step 6: Upload Avro Data to GCS

```bash
# First, convert CSV to Avro (if not already done)
mvn -q exec:java -Dexec.mainClass="com.example.CsvToAvroConverter"

# Upload the Avro file to GCS
gsutil cp input/employees.avro "gs://${BUCKET_NAME}/input/employees.avro"

# Verify upload
gsutil ls -l "gs://${BUCKET_NAME}/input/"
```

---

## Step 7: Create BigQuery Dataset

```bash
# Create dataset in the same region as your bucket
bq mk --location="${REGION}" --dataset "${PROJECT_ID}:employee_data"

# Verify dataset
bq ls --datasets
```

> The table (`enriched_employees`) will be auto-created by the pipeline
> via `CreateDisposition.CREATE_IF_NEEDED`.

---

## Step 8: Set Up Billing

Dataflow requires a linked billing account.

```bash
# List billing accounts
gcloud billing accounts list

# Link billing account to project (replace BILLING_ACCOUNT_ID)
gcloud billing projects link $(gcloud config get-value project) \
  --billing-account=BILLING_ACCOUNT_ID
```

> **Free tier note**: BigQuery offers 10 GB storage and 1 TB queries/month free.
> GCS offers 5 GB storage free. Dataflow charges per vCPU/hour (~$0.056/hr).
> A single test run with 1000 records costs < $0.01.

---

## Step 9: Run the Pipeline

### Option A: DirectRunner (local execution, real GCS/BQ)

```bash
PROJECT_ID=$(gcloud config get-value project)
BUCKET_NAME="${PROJECT_ID}-beam-data"

mvn exec:java -Dexec.mainClass="com.example.GcsAvroToBigQueryPipeline" \
  -Dexec.args="--runner=DirectRunner \
    --project=${PROJECT_ID} \
    --inputAvro=gs://${BUCKET_NAME}/input/employees.avro \
    --outputTable=${PROJECT_ID}:employee_data.enriched_employees \
    --tempLocation=gs://${BUCKET_NAME}/temp"
```

### Option B: DataflowRunner (cloud execution)

```bash
PROJECT_ID=$(gcloud config get-value project)
BUCKET_NAME="${PROJECT_ID}-beam-data"
REGION="us-central1"

mvn exec:java -Dexec.mainClass="com.example.GcsAvroToBigQueryPipeline" \
  -Dexec.args="--runner=DataflowRunner \
    --project=${PROJECT_ID} \
    --region=${REGION} \
    --inputAvro=gs://${BUCKET_NAME}/input/employees.avro \
    --outputTable=${PROJECT_ID}:employee_data.enriched_employees \
    --tempLocation=gs://${BUCKET_NAME}/temp \
    --stagingLocation=gs://${BUCKET_NAME}/staging"
```

### Option C: DataflowRunner with Service Account

```bash
PROJECT_ID=$(gcloud config get-value project)
BUCKET_NAME="${PROJECT_ID}-beam-data"
REGION="us-central1"
SA_EMAIL="qi-etl-sa@${PROJECT_ID}.iam.gserviceaccount.com"

mvn exec:java -Dexec.mainClass="com.example.GcsAvroToBigQueryPipeline" \
  -Dexec.args="--runner=DataflowRunner \
    --project=${PROJECT_ID} \
    --region=${REGION} \
    --serviceAccount=${SA_EMAIL} \
    --inputAvro=gs://${BUCKET_NAME}/input/employees.avro \
    --outputTable=${PROJECT_ID}:employee_data.enriched_employees \
    --tempLocation=gs://${BUCKET_NAME}/temp \
    --stagingLocation=gs://${BUCKET_NAME}/staging"
```

---

## Step 10: Verify Results

### Check Dataflow Job Status
```bash
# List recent Dataflow jobs
gcloud dataflow jobs list --region="${REGION}" --status=all --limit=5

# Get details of a specific job
gcloud dataflow jobs describe JOB_ID --region="${REGION}"
```

### Query BigQuery Output
```bash
# Check row count
bq query --use_legacy_sql=false \
  "SELECT COUNT(*) AS total_rows FROM \`${PROJECT_ID}.employee_data.enriched_employees\`"

# Preview data
bq query --use_legacy_sql=false \
  "SELECT * FROM \`${PROJECT_ID}.employee_data.enriched_employees\` LIMIT 10"

# Verify enrichment — count by department
bq query --use_legacy_sql=false \
  "SELECT department, salary_bracket, COUNT(*) AS count, AVG(salary) AS avg_salary
   FROM \`${PROJECT_ID}.employee_data.enriched_employees\`
   GROUP BY department, salary_bracket
   ORDER BY department, salary_bracket"

# Verify no data loss — compare counts
bq query --use_legacy_sql=false \
  "SELECT COUNT(*) AS bq_rows FROM \`${PROJECT_ID}.employee_data.enriched_employees\`"
# Should match: employees with salary >= 5000 from input
```

### Check GCS Files
```bash
# List temp/staging files (should be cleaned up after successful run)
gsutil ls "gs://${BUCKET_NAME}/temp/"
gsutil ls "gs://${BUCKET_NAME}/staging/"
```

---

## Cleanup (when done)

```bash
# Delete BigQuery dataset and all tables
bq rm -r -f "${PROJECT_ID}:employee_data"

# Delete GCS bucket and all objects
gsutil -m rm -r "gs://${BUCKET_NAME}"

# Delete service account
gcloud iam service-accounts delete "qi-etl-sa@${PROJECT_ID}.iam.gserviceaccount.com"

# Delete project (if created for testing only)
gcloud projects delete ${PROJECT_ID}
```

---

## Troubleshooting

| Issue | Solution |
|-------|----------|
| `403 Forbidden` on GCS | Check IAM roles: `roles/storage.objectAdmin` needed. Run `gcloud auth application-default login`. |
| `403` on BigQuery | Check IAM: `roles/bigquery.dataEditor` + `roles/bigquery.jobUser` needed. |
| `Dataflow API not enabled` | Run `gcloud services enable dataflow.googleapis.com` |
| `No billing account` | Link billing: `gcloud billing projects link PROJECT --billing-account=ID` |
| `Region not found` | Use a valid region: `gcloud compute regions list` |
| `Permission denied on temp bucket` | Ensure the bucket exists and service account has `roles/storage.objectAdmin` |
| `java.lang.ClassNotFoundException: DataflowRunner` | Verify `beam-runners-google-cloud-dataflow-java` is in pom.xml |
| `GOOGLE_APPLICATION_CREDENTIALS not set` | Run `export GOOGLE_APPLICATION_CREDENTIALS="path/to/key.json"` or `gcloud auth application-default login` |

---

## Architecture Diagram

```
                    GCP Environment
┌──────────────────────────────────────────────────┐
│                                                  │
│  ┌──────────┐     ┌──────────────┐     ┌─────┐  │
│  │   GCS    │     │   Dataflow   │     │ BQ  │  │
│  │  Bucket  │────>│   Pipeline   │────>│Table│  │
│  │          │     │              │     │     │  │
│  │ /input/  │     │ 1. Read Avro │     │     │  │
│  │  *.avro  │     │ 2. Filter    │     │     │  │
│  │          │     │ 3. Enrich    │     │     │  │
│  │ /temp/   │     │ 4. Write BQ  │     │     │  │
│  │ /staging/│     │              │     │     │  │
│  └──────────┘     └──────────────┘     └─────┘  │
│                                                  │
│  IAM Roles:                                      │
│  - roles/dataflow.worker                         │
│  - roles/bigquery.dataEditor                     │
│  - roles/bigquery.jobUser                        │
│  - roles/storage.objectAdmin                     │
└──────────────────────────────────────────────────┘
```

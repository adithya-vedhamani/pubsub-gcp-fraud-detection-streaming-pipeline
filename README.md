# Real-time Fraud Detection Pipeline

Event-driven fraud detection system using GCP Pub/Sub, Dataflow (streaming), and BigQuery.

## Architecture

- **Input**: Pub/Sub topic `fraud-transactions-input` (streaming)
- **Processing**: Apache Beam streaming pipeline with heuristic-based fraud detection
- **Output**:
  - Raw transactions → `fraud_detection.transactions_raw` (BigQuery streaming)
  - Fraud alerts → `fraud_detection.fraud_alerts` (BigQuery streaming)
  - Fraud alerts → Pub/Sub topic `fraud-alerts` (for downstream blocking)

## Fraud Detection Heuristics

The system flags transactions as fraudulent based on:

1. **Missing User ID** (Risk: 50)
2. **Invalid Amounts** (Zero/Negative for non-refunds)
3. **Malformed Data** (Amount with embedded currency)
4. **Known Fraud Merchants**
5. **Crypto Exchanges** (Risk: 30)
6. **Large Amounts** (≥£5000: Risk 70, ≥£1000: Risk 40)
7. **Foreign Locations** (Outside UK: Risk 30)
8. **Unusual Transaction Types** (Transfers, ATM withdrawals)

**Risk Threshold**: Transactions with risk score ≥ 50 are flagged as fraudulent.

## Prerequisites

- **OS**: macOS, Linux, or Windows (with WSL)
- **Python**: 3.8 or higher
- **GCP Account**: With billing enabled
- **GCP Project**: With Dataflow, BigQuery, and Pub/Sub APIs enabled
- **gcloud CLI**: Installed and configured

## Step-by-Step Setup Guide

### Step 1: Clone and Navigate to Project

```bash
cd /path/to/pubsub_usecase
```

### Step 2: Install Python Dependencies

```bash
pip install -r requirements.txt
```

**Required packages:**

- `apache-beam[gcp]==2.67.0`
- `google-cloud-bigquery`
- `google-cloud-pubsub`

### Step 3: Configure GCP Credentials

#### 3.1 Install and Authenticate gcloud CLI

If you haven't installed gcloud CLI:

**macOS:**

```bash
brew install google-cloud-sdk
```

**Linux:**

```bash
curl https://sdk.cloud.google.com | bash
exec -l $SHELL
```

**Windows:**
Download and install from [Google Cloud SDK](https://cloud.google.com/sdk/docs/install)

#### 3.2 Authenticate with GCP

```bash
# Login to your Google account
gcloud auth login

# Set application default credentials (required for local development)
gcloud auth application-default login

# Set quota project (replace with your project ID)
gcloud auth application-default set-quota-project your-gcp-project-id
```

#### 3.3 Set Your GCP Project

```bash
gcloud config set project your-gcp-project-id
```

### Step 4: Configure Project Settings

Edit `config.py` and update the following values with your actual GCP resources:

```python
# GCP Configuration
PROJECT = "your-gcp-project-id"  # Replace with your actual GCP project ID
REGION = "us-central1"  # Change if using a different region

# GCS Bucket Configuration
TEMP_LOCATION = "gs://your-bucket-name/temp/"  # Replace with your actual bucket path
STAGING_LOCATION = "gs://your-bucket-name/staging/"  # Replace with your actual bucket path

# Network Configuration (optional, remove if not using VPC)
NETWORK = "your-vpc-network-name"  # Replace with your actual VPC network name
SUBNETWORK = "regions/us-central1/subnetworks/your-subnet-name"  # Replace with your actual subnet path
```

**Note**: If you're not using a VPC, you'll need to remove the `--network` and `--subnetwork` flags from `pipeline.py` in the `create_pipeline_options()` function.

### Step 5: Create GCS Bucket (if not exists)

```bash
# Create bucket for Dataflow temp and staging files
gsutil mb -p your-gcp-project-id -l us-central1 gs://your-bucket-name

# Create temp and staging directories
gsutil mkdir gs://your-bucket-name/temp
gsutil mkdir gs://your-bucket-name/staging
```

### Step 6: Create Pub/Sub Topics

```bash
# Create input topic for transactions
gcloud pubsub topics create fraud-transactions-input --project=your-gcp-project-id

# Create output topic for fraud alerts
gcloud pubsub topics create fraud-alerts --project=your-gcp-project-id
```

### Step 7: Create Pub/Sub Subscription

```bash
# Delete existing subscription if it exists (optional)
gcloud pubsub subscriptions delete fraud-transactions-input-sub \
  --project=your-gcp-project-id

# Create subscription for the input topic
gcloud pubsub subscriptions create fraud-transactions-input-sub \
  --topic=fraud-transactions-input \
  --project=your-gcp-project-id
```

### Step 8: Create BigQuery Dataset

```bash
# Create BigQuery dataset
bq mk --dataset --location=us-central1 your-gcp-project-id:fraud_detection
```

**Note**: The pipeline will automatically create the tables (`transactions_raw` and `fraud_alerts`) when it runs, but you can also create them manually if needed.

### Step 9: Enable Required GCP APIs

Ensure the following APIs are enabled in your GCP project:

```bash
gcloud services enable dataflow.googleapis.com
gcloud services enable bigquery.googleapis.com
gcloud services enable pubsub.googleapis.com
gcloud services enable storage-component.googleapis.com
```

### Step 10: Prepare Test Data

Ensure you have a `data.json` file with transaction data. The file should contain an array of transaction objects with the following structure:

```json
[
  {
    "transaction_id": "tx_001",
    "timestamp": "2025-01-15T10:30:00Z",
    "user_id": "user_123",
    "account_number": "ACC001",
    "amount": 150.50,
    "currency": "GBP",
    "merchant_id": "merchant_abc",
    "location": "London, UK",
    "device_id": "device_001",
    "transaction_type": "purchase"
  }
]
```

### Step 11: Publish Test Data to Pub/Sub

```bash
python publish_to_pubsub.py
```

This script will:

- Load transactions from `data.json`
- Publish each transaction as a separate message to the Pub/Sub topic
- Print progress for each published transaction

**Expected output:**

```bash
Publishing 100 transactions to projects/your-gcp-project-id/topics/fraud-transactions-input...
[1/100] Published transaction: tx_001
[2/100] Published transaction: tx_002
...
Successfully published 100 transactions to Pub/Sub!
```

### Step 12: Run the Streaming Pipeline

```bash
python pipeline.py
```

**What happens:**

1. The pipeline connects to your GCP project
2. Creates BigQuery tables if they don't exist
3. Creates Pub/Sub subscription if it doesn't exist
4. Starts reading from Pub/Sub subscription (streaming)
5. Processes transactions in real-time:
   - Parses and normalizes data
   - Applies fraud detection rules
   - Writes raw transactions to BigQuery
   - Writes fraud alerts to BigQuery
   - Publishes fraud alerts to Pub/Sub

**Note**: The pipeline runs as a streaming Dataflow job. You can monitor it in the GCP Console under Dataflow.

### Step 13: Monitor the Pipeline

#### View in GCP Console

1. **Dataflow Jobs**: [Dataflow Console](https://console.cloud.google.com/dataflow/jobs)
2. **BigQuery**: [BigQuery Console](https://console.cloud.google.com/bigquery)
3. **Pub/Sub**: [Pub/Sub Console](https://console.cloud.google.com/cloudpubsub)

#### Check Pipeline Logs

```bash
# View Dataflow job logs
gcloud dataflow jobs list --project=your-gcp-project-id
```

## Viewing Results

### Query Fraud Alerts

```sql
SELECT 
  transaction_id,
  user_id,
  amount,
  fraud_flags,
  risk_score,
  detected_at
FROM `your-gcp-project-id.fraud_detection.fraud_alerts`
ORDER BY risk_score DESC
LIMIT 100;
```

### Query All Transactions with Fraud Status

```sql
SELECT 
  tx.transaction_id,
  tx.amount,
  tx.merchant_id,
  tx.location,
  fa.fraud_flags,
  fa.risk_score,
  CASE WHEN fa.transaction_id IS NOT NULL THEN 'FRAUD' ELSE 'CLEAN' END AS status
FROM `your-gcp-project-id.fraud_detection.transactions_raw` tx
LEFT JOIN `your-gcp-project-id.fraud_detection.fraud_alerts` fa
  ON tx.transaction_id = fa.transaction_id
ORDER BY tx.ingested_at DESC
LIMIT 100;
```

### Query Recent Transactions

```sql
SELECT 
  transaction_id,
  timestamp,
  user_id,
  amount,
  currency,
  merchant_id,
  location,
  transaction_type,
  ingested_at
FROM `your-gcp-project-id.fraud_detection.transactions_raw`
ORDER BY ingested_at DESC
LIMIT 100;
```

## Key Performance Indicators (KPIs)

See `kpi.txt` for detailed SQL queries to calculate:

1. **Time to Detection (TTD)** - Average milliseconds from ingestion to detection
2. **Alert Rate** - Percentage of transactions flagged as fraud
3. **Alerted Amount Share** - Percentage of total transaction amount flagged
4. **Top Fraud Patterns** - Distribution of fraud flags
5. **Alerts by Channel** - Distribution by transaction type
6. **Alerts Trend** - Hourly trend of fraud alerts
7. **High-Risk Alert Share** - Percentage of alerts with risk_score ≥ 80
8. **Average Amount Comparison** - Alerted vs non-alerted transactions
9. **Top Merchants by Alerts** - Merchants with most fraud alerts

**Note**: Replace `your-gcp-project-id` with your actual project ID in all SQL queries.

## Project Structure

```text
pubsub_usecase/
├── config.py                 # Configuration file (update with your GCP details)
├── cleaning.py               # Data cleaning and normalization functions
├── fraud_detection.py        # Fraud detection rules and logic
├── pipeline.py               # Main streaming pipeline
├── publish_to_pubsub.py      # Script to publish test data
├── data.json                 # Sample transaction data
├── requirements.txt          # Python dependencies
├── kpi.txt                   # SQL queries for KPIs
└── README.md                 # This file
```

## Configuration

All configuration is centralized in `config.py`. Key settings:

- **GCP Project Settings**: Project ID, region, bucket paths
- **Network Settings**: VPC and subnet configuration (optional)
- **Fraud Detection Rules**: Thresholds, merchant lists, risk scores
- **Pipeline Settings**: Machine type, worker count, autoscaling

## Troubleshooting

### Common Issues

1. **Authentication Error**

   ```bash
   # Re-authenticate
   gcloud auth application-default login
   ```

2. **Permission Denied**
   - Ensure your account has the following roles:
     - Dataflow Worker
     - BigQuery Data Editor
     - Pub/Sub Editor
     - Storage Admin

3. **Bucket Not Found**
   - Verify bucket exists: `gsutil ls gs://your-bucket-name`
   - Check bucket permissions

4. **Topic Not Found**
   - Verify topics exist: `gcloud pubsub topics list`
   - Check topic names match `config.py`

5. **BigQuery Table Creation Fails**
   - Ensure dataset exists
   - Check BigQuery API is enabled
   - Verify location matches region in config

### Check Pipeline Status

```bash
# List running Dataflow jobs
gcloud dataflow jobs list --project=your-gcp-project-id --status=active

# View job details
gcloud dataflow jobs describe JOB_ID --project=your-gcp-project-id
```

## Next Steps

- **Scale the Pipeline**: Adjust `NUM_WORKERS` and `MACHINE_TYPE` in `config.py`
- **Customize Rules**: Modify fraud detection rules in `fraud_detection.py`
- **Add ML Models**: Integrate ML-based fraud detection alongside heuristics
- **Set Up Monitoring**: Create dashboards in Data Studio or Looker
- **Implement Alerting**: Set up Cloud Monitoring alerts for high fraud rates

## Cost Optimization Tips

1. **Use DirectRunner for Testing**: Set `RUNNER = "DirectRunner"` in `config.py` for local testing
2. **Adjust Worker Count**: Start with fewer workers and scale based on throughput
3. **Set Up Budget Alerts**: Configure billing alerts in GCP Console
4. **Use Preemptible Workers**: Add `--use_public_ips=false` and consider preemptible VMs for cost savings

## License

This project is provided as-is for educational and demonstration purposes.

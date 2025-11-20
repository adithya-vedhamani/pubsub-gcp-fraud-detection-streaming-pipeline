"""
Configuration file for Fraud Detection Pipeline
All sensitive credentials and configuration values are stored here.
"""

# GCP Configuration
PROJECT = "your-gcp-project-id"  # Replace with your actual GCP project ID
REGION = "us-central1"
RUNNER = "DataflowRunner"
DATASET_RAW = "fraud_detection"
DATASET_FRAUD = "fraud_detection"
TABLE_RAW = "transactions_raw"
TABLE_FRAUD = "fraud_alerts"

# GCS Bucket Configuration
TEMP_LOCATION = "gs://your-bucket-name/temp/"  # Replace with your actual bucket path
STAGING_LOCATION = "gs://your-bucket-name/staging/"  # Replace with your actual bucket path

# Network Configuration
NETWORK = "your-vpc-network-name"  # Replace with your actual VPC network name
SUBNETWORK = "regions/us-central1/subnetworks/your-subnet-name"  # Replace with your actual subnet path

# Pub/Sub Topics
PUBSUB_INPUT_TOPIC = f"projects/{PROJECT}/topics/fraud-transactions-input"
PUBSUB_ALERT_TOPIC = f"projects/{PROJECT}/topics/fraud-alerts"
PUBSUB_INPUT_SUBSCRIPTION = f"projects/{PROJECT}/subscriptions/fraud-transactions-input-sub"

# Pub/Sub Topic Name (for publish_to_pubsub.py)
PUBSUB_TOPIC_NAME = "fraud-transactions-input"

# Dataflow Pipeline Options
MACHINE_TYPE = "n1-standard-4"
NUM_WORKERS = 2
AUTOSCALING_ALGORITHM = "THROUGHPUT_BASED"

# Fraud Detection Rules Configuration
FRAUD_MERCHANTS = ['known_fraud_merchant', 'adult_content_provider']
CRYPTO_EXCHANGES = ['crypto_exchange_abc']
LARGE_AMOUNT_THRESHOLD = 1000.0
VERY_LARGE_AMOUNT_THRESHOLD = 5000.0
FRAUD_RISK_THRESHOLD = 50

# Location validation (UK locations)
VALID_LOCATIONS = [
    'Uk', 'United Kingdom', 'London', 'Manchester', 'Birmingham', 
    'Cardiff', 'Edinburgh', 'Glasgow', 'Leeds', 'Bristol'
]

# Unusual transaction types
UNUSUAL_TRANSACTION_TYPES = ['mobile_transfer', 'online_transfer', 'atm_withdrawal']

# Window configuration for deduplication
DEDUP_WINDOW_SECONDS = 300


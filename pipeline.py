"""
Real-time Event-driven Fraud Detection Pipeline
Reads transaction data from Pub/Sub, applies heuristic fraud detection rules,
and streams results to BigQuery tables in real-time.
"""

import json
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam import window
from google.cloud import bigquery
from google.cloud import pubsub_v1

import config
from cleaning import ParsePubSubMessage, NormalizeTransaction
from fraud_detection import DetectFraud


def create_pipeline_options():
    """Create pipeline options for streaming Dataflow."""
    options = PipelineOptions([
        '--project=' + config.PROJECT,
        '--region=' + config.REGION,
        '--runner=' + config.RUNNER,
        '--temp_location=' + config.TEMP_LOCATION,
        '--staging_location=' + config.STAGING_LOCATION,
        '--network=' + config.NETWORK,
        '--subnetwork=' + config.SUBNETWORK,
        '--no_use_public_ips',
        '--streaming',
        '--save_main_session',
        f'--machine_type={config.MACHINE_TYPE}',
        f'--num_workers={config.NUM_WORKERS}',
        '--enable_streaming_engine',
        f'--autoscaling_algorithm={config.AUTOSCALING_ALGORITHM}'
    ])
    return options


def ensure_bigquery_resources():
    """Ensure BigQuery dataset and tables exist with the expected schemas."""
    client = bigquery.Client(project=config.PROJECT)

    # Ensure dataset exists
    dataset_id = f"{config.PROJECT}.{config.DATASET_RAW}"
    try:
        client.get_dataset(dataset_id)
    except Exception:
        ds = bigquery.Dataset(dataset_id)
        ds.location = config.REGION  # Ensure dataset is created in an allowed location
        client.create_dataset(ds, exists_ok=True)

    # Raw transactions table schema
    raw_table_id = f"{config.PROJECT}.{config.DATASET_RAW}.{config.TABLE_RAW}"
    raw_schema = [
        bigquery.SchemaField('transaction_id', 'STRING'),
        bigquery.SchemaField('timestamp', 'STRING'),
        bigquery.SchemaField('timestamp_normalized', 'TIMESTAMP'),
        bigquery.SchemaField('ingested_at', 'TIMESTAMP'),
        bigquery.SchemaField('user_id', 'STRING'),
        bigquery.SchemaField('account_number', 'STRING'),
        bigquery.SchemaField('amount', 'FLOAT'),
        bigquery.SchemaField('currency', 'STRING'),
        bigquery.SchemaField('merchant_id', 'STRING'),
        bigquery.SchemaField('location', 'STRING'),
        bigquery.SchemaField('location_normalized', 'STRING'),
        bigquery.SchemaField('device_id', 'STRING'),
        bigquery.SchemaField('transaction_type', 'STRING'),
    ]
    try:
        client.get_table(raw_table_id)
    except Exception:
        table = bigquery.Table(raw_table_id, schema=raw_schema)
        client.create_table(table, exists_ok=True)

    # Fraud alerts table schema
    fraud_table_id = f"{config.PROJECT}.{config.DATASET_FRAUD}.{config.TABLE_FRAUD}"
    fraud_schema = [
        bigquery.SchemaField('transaction_id', 'STRING'),
        bigquery.SchemaField('timestamp', 'STRING'),
        bigquery.SchemaField('ingested_at', 'TIMESTAMP'),
        bigquery.SchemaField('user_id', 'STRING'),
        bigquery.SchemaField('account_number', 'STRING'),
        bigquery.SchemaField('amount', 'FLOAT'),
        bigquery.SchemaField('currency', 'STRING'),
        bigquery.SchemaField('merchant_id', 'STRING'),
        bigquery.SchemaField('location', 'STRING'),
        bigquery.SchemaField('device_id', 'STRING'),
        bigquery.SchemaField('transaction_type', 'STRING'),
        bigquery.SchemaField('fraud_flags', 'STRING'),
        bigquery.SchemaField('risk_score', 'INTEGER'),
        bigquery.SchemaField('detected_at', 'TIMESTAMP'),
    ]
    try:
        client.get_table(fraud_table_id)
    except Exception:
        table = bigquery.Table(fraud_table_id, schema=fraud_schema)
        client.create_table(table, exists_ok=True)


def ensure_pubsub_subscription():
    """Ensure an input subscription exists for the input topic."""
    subscriber = pubsub_v1.SubscriberClient()
    topic_path = config.PUBSUB_INPUT_TOPIC
    subscription_path = config.PUBSUB_INPUT_SUBSCRIPTION

    try:
        subscriber.get_subscription(request={"subscription": subscription_path})
    except Exception:
        # Create subscription with default ack deadline and message retention
        subscriber.create_subscription(
            request={
                "name": subscription_path,
                "topic": topic_path,
            }
        )


def run():
    """Run the streaming fraud detection pipeline."""
    
    # Ensure BQ dataset and tables exist to avoid runtime insert errors
    ensure_bigquery_resources()
    # Ensure Pub/Sub subscription exists to read messages reliably
    ensure_pubsub_subscription()

    options = create_pipeline_options()
    
    with beam.Pipeline(options=options) as p:
        # Read transactions from Pub/Sub subscription (only messages published after the job starts)
        transactions = (p
            | 'ReadFromPubSub' >> beam.io.ReadFromPubSub(subscription=config.PUBSUB_INPUT_SUBSCRIPTION)
            | 'ParsePubSubMessage' >> beam.ParDo(ParsePubSubMessage())
            | 'NormalizeTransaction' >> beam.ParDo(NormalizeTransaction())
        )
        
        # Project only fields required by the RAW BigQuery schema
        transactions_bq_rows = (transactions
            | 'ProjectRawSchema' >> beam.Map(lambda x: {
                'transaction_id': x.get('transaction_id'),
                'timestamp': x.get('timestamp'),
                'timestamp_normalized': x.get('timestamp_normalized'),
                'ingested_at': x.get('ingested_at'),
                'user_id': x.get('user_id'),
                'account_number': x.get('account_number'),
                'amount': x.get('amount'),
                'currency': x.get('currency'),
                'merchant_id': x.get('merchant_id'),
                'location': x.get('location'),
                'location_normalized': x.get('location_normalized'),
                'device_id': x.get('device_id'),
                'transaction_type': x.get('transaction_type'),
            })
        )

        # Write raw transactions to BigQuery (streaming)
        _ = (transactions_bq_rows
            | 'WriteRawTransactions' >> beam.io.WriteToBigQuery(
                table=f'{config.PROJECT}:{config.DATASET_RAW}.{config.TABLE_RAW}',
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
                schema={
                    'fields': [
                        {'name': 'transaction_id', 'type': 'STRING'},
                        {'name': 'timestamp', 'type': 'STRING'},
                        {'name': 'timestamp_normalized', 'type': 'TIMESTAMP'},
                        {'name': 'ingested_at', 'type': 'TIMESTAMP'},
                        {'name': 'user_id', 'type': 'STRING'},
                        {'name': 'account_number', 'type': 'STRING'},
                        {'name': 'amount', 'type': 'FLOAT'},
                        {'name': 'currency', 'type': 'STRING'},
                        {'name': 'merchant_id', 'type': 'STRING'},
                        {'name': 'location', 'type': 'STRING'},
                        {'name': 'location_normalized', 'type': 'STRING'},
                        {'name': 'device_id', 'type': 'STRING'},
                        {'name': 'transaction_type', 'type': 'STRING'},
                    ]
                },
                additional_bq_parameters={'ignoreUnknownValues': True}
            )
        )
        
        # Detect fraud
        fraud_detected = (transactions
            | 'DetectFraud' >> beam.ParDo(DetectFraud())
        )
        
        # Filter fraud alerts only
        fraud_alerts = (fraud_detected
            | 'FilterFraudOnly' >> beam.Filter(lambda x: x.get('is_fraud', False))
        )

        # Deduplicate fraud alerts by transaction_id within a short window
        fraud_alerts_dedup = (fraud_alerts
            | 'WindowFraudAlerts' >> beam.WindowInto(window.FixedWindows(config.DEDUP_WINDOW_SECONDS))
            | 'KeyAlertsByTxId' >> beam.Map(lambda x: (x.get('transaction_id'), x))
            | 'GroupAlertsByTxId' >> beam.GroupByKey()
            | 'PickFirstAlertPerTx' >> beam.Map(lambda kv: sorted(list(kv[1]), key=lambda r: r.get('detected_at'))[0] if kv[1] else None)
            | 'FilterPickedAlerts' >> beam.Filter(lambda x: x is not None)
        )
        
        # Project only fields required by the BigQuery schema to avoid insert errors from unknown fields
        fraud_alerts_bq_rows = (fraud_alerts_dedup
            | 'ProjectFraudAlertSchema' >> beam.Map(lambda x: {
                'transaction_id': x.get('transaction_id'),
                'timestamp': x.get('timestamp'),
                'ingested_at': x.get('ingested_at'),
                'user_id': x.get('user_id'),
                'account_number': x.get('account_number'),
                'amount': x.get('amount'),
                'currency': x.get('currency'),
                'merchant_id': x.get('merchant_id'),
                'location': x.get('location'),
                'device_id': x.get('device_id'),
                'transaction_type': x.get('transaction_type'),
                'fraud_flags': x.get('fraud_flags'),
                'risk_score': x.get('risk_score'),
                'detected_at': x.get('detected_at'),
            })
        )

        # Write fraud alerts to BigQuery (streaming)
        _ = (fraud_alerts_bq_rows
            | 'WriteFraudAlerts' >> beam.io.WriteToBigQuery(
                table=f'{config.PROJECT}:{config.DATASET_FRAUD}.{config.TABLE_FRAUD}',
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
                schema={
                    'fields': [
                        {'name': 'transaction_id', 'type': 'STRING'},
                        {'name': 'timestamp', 'type': 'STRING'},
                        {'name': 'ingested_at', 'type': 'TIMESTAMP'},
                        {'name': 'user_id', 'type': 'STRING'},
                        {'name': 'account_number', 'type': 'STRING'},
                        {'name': 'amount', 'type': 'FLOAT'},
                        {'name': 'currency', 'type': 'STRING'},
                        {'name': 'merchant_id', 'type': 'STRING'},
                        {'name': 'location', 'type': 'STRING'},
                        {'name': 'device_id', 'type': 'STRING'},
                        {'name': 'transaction_type', 'type': 'STRING'},
                        {'name': 'fraud_flags', 'type': 'STRING'},
                        {'name': 'risk_score', 'type': 'INTEGER'},
                        {'name': 'detected_at', 'type': 'TIMESTAMP'},
                    ]
                },
                additional_bq_parameters={'ignoreUnknownValues': True}
            )
        )
        
        # Publish fraud alerts to Pub/Sub topic
        _ = (fraud_alerts_dedup
            | 'ConvertToJSON' >> beam.Map(lambda x: json.dumps(x).encode('utf-8'))
            | 'PublishToPubSub' >> beam.io.WriteToPubSub(topic=config.PUBSUB_ALERT_TOPIC)
        )
    
    print("Streaming pipeline started successfully!")


if __name__ == '__main__':
    run()


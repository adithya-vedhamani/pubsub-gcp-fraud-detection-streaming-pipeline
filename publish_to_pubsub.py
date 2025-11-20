"""
Helper script to publish transaction data to Pub/Sub topic.
This simulates real-time transaction events from banking systems.
"""

import json
from google.cloud import pubsub_v1
import time
import config

# Load transactions from JSON file
with open('data.json', 'r') as f:
    transactions = json.load(f)

# Initialize Pub/Sub publisher
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(config.PROJECT, config.PUBSUB_TOPIC_NAME)

print(f"Publishing {len(transactions)} transactions to {topic_path}...")

# Publish each transaction as a separate message
for i, transaction in enumerate(transactions, 1):
    message = json.dumps(transaction).encode('utf-8')
    future = publisher.publish(topic_path, message)
    print(f"[{i}/{len(transactions)}] Published transaction: {transaction.get('transaction_id')}")
    time.sleep(0.1)  # Small delay to simulate real-time events

print(f"\nSuccessfully published {len(transactions)} transactions to Pub/Sub!")


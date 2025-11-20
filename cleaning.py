"""
Data cleaning and normalization functions for fraud detection pipeline.
"""

import json
import re
from datetime import datetime
import apache_beam as beam


class ParsePubSubMessage(beam.DoFn):
    """Parse Pub/Sub messages and yield transaction objects."""
    
    def process(self, element):
        """Parse Pub/Sub message and extract transaction."""
        try:
            message = element.decode('utf-8')
            transaction = json.loads(message)
            yield transaction
        except Exception as e:
            print(f"Error parsing Pub/Sub message: {e}")
            return


class NormalizeTransaction(beam.DoFn):
    """Normalize transaction data for consistent processing."""
    
    def process(self, element):
        """Normalize transaction fields."""
        try:
            tx = element.copy()
            
            # Normalize timestamp
            timestamp = tx.get('timestamp', '')
            if 'T' in timestamp:
                tx['timestamp_normalized'] = timestamp
            elif ' ' in timestamp:
                # Convert "2025-10-02 09:10:00" to ISO format
                tx['timestamp_normalized'] = timestamp.replace(' ', 'T') + 'Z'
            else:
                tx['timestamp_normalized'] = timestamp
            
            # Normalize currency to uppercase
            tx['currency'] = tx.get('currency', 'GBP').upper()
            
            # Normalize location to title case
            location = tx.get('location', '').strip()
            tx['location_normalized'] = location.title()
            
            # Normalize merchant_id to lowercase
            tx['merchant_id'] = tx.get('merchant_id', '').lower()
            
            # Normalize transaction_type to snake_case lowercase
            tx_type = tx.get('transaction_type', '').lower().replace(' ', '_')
            tx['transaction_type'] = tx_type
            
            # Parse amount (handle string amounts like "25.50 GBP")
            amount = tx.get('amount', 0)
            if isinstance(amount, str):
                # Extract numeric value
                match = re.search(r'[\d.]+', amount)
                amount = float(match.group()) if match else 0.0
            try:
                tx['amount'] = float(amount)
            except (ValueError, TypeError):
                tx['amount'] = 0.0

            # Add processing-time ingestion timestamp for realistic TTD
            tx['ingested_at'] = datetime.utcnow().isoformat() + 'Z'
            
            yield tx
            
        except Exception as e:
            print(f"Error normalizing transaction: {e}")
            return


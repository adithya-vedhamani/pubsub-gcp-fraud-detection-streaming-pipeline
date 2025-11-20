"""
Fraud detection logic and rules for the fraud detection pipeline.
"""

import json
from datetime import datetime
import apache_beam as beam
import config


class DetectFraud(beam.DoFn):
    """Apply heuristic-based fraud detection rules."""
    
    def process(self, element):
        """Detect fraud patterns in transaction."""
        tx = element
        fraud_flags = []
        risk_score = 0
        
        # Rule 1: Missing user_id
        if not tx.get('user_id') or tx.get('user_id') == 'null':
            fraud_flags.append('MISSING_USER_ID')
            risk_score += 50
        
        # Rule 2: Invalid amount (zero or negative for non-refunds)
        amount = tx.get('amount', 0)
        tx_type = tx.get('transaction_type', '')
        if amount == 0 and 'refund' not in tx_type:
            fraud_flags.append('ZERO_AMOUNT')
            risk_score += 20
        elif amount < 0 and 'refund' not in tx_type:
            fraud_flags.append('NEGATIVE_AMOUNT')
            risk_score += 25
        
        # Rule 3: Malformed amount
        if isinstance(tx.get('amount'), str):
            fraud_flags.append('MALFORMED_AMOUNT')
            risk_score += 15
        
        # Rule 4: Known fraud merchants
        merchant = tx.get('merchant_id', '').lower()
        if merchant in config.FRAUD_MERCHANTS:
            fraud_flags.append('FRAUDULENT_MERCHANT')
            risk_score += 100
        
        # Rule 5: Crypto exchange
        if merchant in config.CRYPTO_EXCHANGES:
            fraud_flags.append('CRYPTO_EXCHANGE')
            risk_score += 30
        
        # Rule 6: Large amount
        if amount >= config.VERY_LARGE_AMOUNT_THRESHOLD:
            fraud_flags.append('VERY_LARGE_AMOUNT')
            risk_score += 70
        elif amount >= config.LARGE_AMOUNT_THRESHOLD:
            fraud_flags.append('LARGE_AMOUNT')
            risk_score += 40
        
        # Rule 7: Location mismatch (simple heuristic: country in location)
        location = tx.get('location_normalized', '')
        if location and not any(country in location for country in config.VALID_LOCATIONS):
            fraud_flags.append('FOREIGN_LOCATION')
            risk_score += 30
        
        # Rule 8: Unusual transaction type
        if tx_type in config.UNUSUAL_TRANSACTION_TYPES:
            fraud_flags.append('UNUSUAL_TRANSACTION_TYPE')
            risk_score += 20
        
        # Mark as fraud if risk score exceeds threshold
        is_fraud = risk_score >= config.FRAUD_RISK_THRESHOLD
        tx['is_fraud'] = is_fraud
        tx['fraud_flags'] = json.dumps(fraud_flags)
        tx['risk_score'] = risk_score
        
        # Add detection timestamp
        tx['detected_at'] = datetime.utcnow().isoformat() + 'Z'
        
        return [tx]


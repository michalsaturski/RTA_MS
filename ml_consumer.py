from kafka import KafkaConsumer, KafkaProducer
from datetime import datetime
import json, requests

consumer = KafkaConsumer('transactions', bootstrap_servers='broker:9092',
    auto_offset_reset='earliest', group_id='ml-scoring',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')))

alert_producer = KafkaProducer(bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'))

API_URL = "http://localhost:8001/score"

# TWÓJ KOD
# Dla każdej transakcji:
# 1. Wyciągnij cechy (amount, hour z timestamp, is_electronics, tx_per_day=5)
# 2. requests.post(API_URL, json=features)
# 3. Jeśli is_fraud: wyślij do tematu 'alerts', wypisz ALERT

for message in consumer:
    tx = message.value
    amount = tx.get('amount', 0.0)
    hour = int(tx['timestamp'].split('T')[1].split(':')[0])
    is_electronics = 1 if tx.get('category') == 'elektronika' else 0
    tx_per_day = 5
    
    features = {
        "amount": amount,
        "hour": hour,
        "is_electronics": is_electronics,
        "tx_per_day": tx_per_day
    }
    
    try:
        response = requests.post(API_URL, json=features)
        response.raise_for_status()
        result = response.json()
        
        if result.get('is_fraud'):
            alert_msg = tx.copy()
            alert_msg['ml_fraud_probability'] = result.get('fraud_probability')
            alert_producer.send('alerts', value=alert_msg)
            
            print(f"ALERT: {tx['tx_id']:<6} | Kwota: {amount:7.2f} PLN | Prawdop. fraudu: {result.get('fraud_probability'):.4f}")
    
    except requests.exceptions.RequestException as e:
        print(f"Błąd połączenia z API dla TX {tx.get('tx_id')}: {e}")

alert_producer.flush()

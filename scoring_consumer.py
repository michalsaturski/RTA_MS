from kafka import KafkaConsumer, KafkaProducer
import json

consumer = KafkaConsumer('transactions', bootstrap_servers='broker:9092',
    auto_offset_reset='earliest', group_id='scoring-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')))

alert_producer = KafkaProducer(bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'))

def score_transaction(tx):
    score = 0
    rules = []
    
    amount = tx.get('amount', 0.0)
    category = tx.get('category', '')
    
    if 'hour' in tx:
        hour = tx['hour']
    elif 'timestamp' in tx:
        hour = int(tx['timestamp'].split('T')[1].split(':')[0])
    else:
        hour = 12 

    if amount > 3000.0:
        score += 3
        rules.append('R1')
    if category == 'elektronika' and amount > 1500.0:
        score += 2
        rules.append('R2')
    if hour < 6:
        score += 2
        rules.append('R3')
        
    return score, rules

for message in consumer:
    tx = message.value
    
    score, rules = score_transaction(tx)
    
    # 2. Sprawdzamy warunek
    if score >= 3:
        alert_msg = tx.copy()
        alert_msg['risk_score'] = score
        alert_msg['triggered_rules'] = rules
        
        alert_producer.send('alerts', value=alert_msg)
        
        print(f"ALERT")

# TWÓJ KOD
# Dla każdej transakcji: scoruj, jeśli >= 3: wyślij do 'alerts' i wypisz ALERT

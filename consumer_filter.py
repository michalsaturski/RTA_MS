from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest',
    group_id='filter-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

for message in consumer:
    tx = message.value
    
    if tx['amount'] > 1000.0:
        print(f"ALERT")
        print(f"   ID: {tx['tx_id']} | Kwota: {tx['amount']:.2f} PLN | Sklep: {tx['store']} | Kategoria: {tx['category']}")
        print("-" * 50)

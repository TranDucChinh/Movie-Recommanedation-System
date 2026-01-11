import json
import time
from kafka import KafkaProducer
import datetime

producer = KafkaProducer(bootstrap_servers=['kafka-broker-1:19091', 'kafka-broker-2:29092'])
print('Connected to Kafka')

data = [
    {'user_id': 1, 'movie_id': 100, 'rating': 4.5},
    {'user_id': 2, 'movie_id': 200, 'rating': 3.5},
    {'user_id': 3, 'movie_id': 150, 'rating': 5.0},
]

for i, record in enumerate(data):
    record['timestamp'] = int(datetime.datetime.now().timestamp() * 1000)
    producer.send('user_interactions', json.dumps(record).encode('utf-8'))
    print(f'Sent {i+1}: {record}')
    time.sleep(0.5)

producer.flush()
producer.close()
print('Done!')

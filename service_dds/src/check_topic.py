import os
import json
from confluent_kafka import Consumer

print('SCRIPT START', flush=True)
print('Topic:', os.environ['KAFKA_DESTINATION_TOPIC'], flush=True)

c = Consumer({
    'bootstrap.servers': f"{os.environ['KAFKA_HOST']}:{os.environ['KAFKA_PORT']}",
    'security.protocol': 'SASL_SSL',
    'ssl.ca.location': '/crt/YandexInternalRootCA.crt',
    'sasl.mechanism': 'SCRAM-SHA-512',
    'sasl.username': os.environ['KAFKA_CONSUMER_USERNAME'],
    'sasl.password': os.environ['KAFKA_CONSUMER_PASSWORD'],
    'group.id': 'check_dds_topic_group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
})
print('CONSUMER CREATED', flush=True)
c.subscribe([os.environ['KAFKA_DESTINATION_TOPIC']])

shown = 0
attempts = 0
while attempts < 6 and shown < 3:   # 6 попыток x 5 сек = до 30 секунд
    msg = c.poll(5.0)
    attempts += 1
    print(f'poll #{attempts}', flush=True)
    if msg is None:
        continue
    if msg.error():
        print('ERR:', msg.error(), flush=True)
        continue
    print(json.dumps(json.loads(msg.value()), indent=2)[:3000], flush=True)
    shown += 1
c.close()
print('SCRIPT END, messages shown:', shown, flush=True)

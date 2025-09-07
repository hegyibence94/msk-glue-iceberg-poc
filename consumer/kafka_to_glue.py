from confluent_kafka import Consumer
import socket
import time
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
import glue_client 
from datetime import datetime
import json

BROKERS = 'b-1-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198,b-3-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198,b-2-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198'
region= 'eu-central-1'

def oauth_cb(oauth_config):
    auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(region)
    return auth_token, expiry_ms/1000

c = Consumer({
    'bootstrap.servers': BROKERS,
    'client.id': socket.gethostname(),
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'OAUTHBEARER',
    'oauth_cb': oauth_cb,
    'group.id': 'modem_data_consumer_group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit' : False
})

c.subscribe(['modem_data'])

print("Starting consumer!")

records = []

while True:
    msg = c.poll(5)
    if msg is None:
        continue
    if msg.error():
        print("Consumer error: {}".format(msg.error()))
        continue

    record = json.loads(msg.value().decode("utf-8"))
    record["event_time"] = datetime.strptime(record["event_time"], "%Y-%m-%d %H:%M:%S")

    print(f'💬  Partition: {msg.partition()}, key: {msg.key()}, Message: {str(record)[0:50]}...')
    records.append(record)
    if len(records) == 25:
        glue_client.append_to_table(records)
        records.clear()
        c.commit(asynchronous=False)

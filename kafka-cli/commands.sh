

~/apache/kafka_2.12-3.8.1/bin/kafka-topics.sh \
  --bootstrap-server b-1-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198,b-3-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198,b-2-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198  \
  --command-config ./client.properties \
  --list

~/apache/kafka_2.12-3.8.1/bin/kafka-topics.sh \
  --bootstrap-server b-1-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198,b-3-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198,b-2-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198  \
  --command-config ./client.properties \
  --create \
  --topic modem_data \
  --partitions 3


  ~/apache/kafka_2.12-3.8.1/bin/kafka-topics.sh \
  --bootstrap-server b-1-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198,b-3-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198,b-2-public.bhegypockafka.e0rz91.c2.kafka.eu-central-1.amazonaws.com:9198  \
  --command-config ./client.properties \
  --describe \
  --topic modem_data 
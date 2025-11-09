#!/usr/bin/env bash

kafka-topics --bootstrap-server localhost:19092 --command-config client-main.properties \
  --create --topic shop.products.raw --partitions 3 --replication-factor 2

kafka-topics --bootstrap-server localhost:19092 --command-config client-main.properties \
  --create --topic shop.products.filtered --partitions 3 --replication-factor 2

kafka-topics --bootstrap-server localhost:19092 --command-config client-main.properties \
  --create --topic shop.banned --partitions 1 --replication-factor 2

kafka-topics --bootstrap-server localhost:19092 --command-config client-main.properties \
  --create --topic client.queries --partitions 3 --replication-factor 2

kafka-topics --bootstrap-server localhost:19092 --command-config client-main.properties \
  --create --topic client.recommendations --partitions 3 --replication-factor 2

# TODO: Add ACLs
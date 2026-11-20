#!/usr/bin/env bash
set -euo pipefail
# Refuse drift rather than repartitioning (which can break aggregate order).
ensure_topic() {
 local topic=$1 partitions=$2 policy=$3
 shift 3
 timeout 30 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic "$topic" --partitions "$partitions" --replication-factor 1 --config "cleanup.policy=$policy" "$@"
 local description settings
 description=$(timeout 30 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic "$topic")
 printf '%s' "$description" | grep -E "PartitionCount:[[:space:]]*$partitions([[:space:]]|$)" >/dev/null
 printf '%s' "$description" | grep -E 'ReplicationFactor:[[:space:]]*1([[:space:]]|$)' >/dev/null
 settings=$(timeout 30 /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --entity-type topics --entity-name "$topic" --describe --all)
 printf '%s' "$settings" | grep -E "^[[:space:]]*cleanup.policy=$policy([[:space:]]|$)" >/dev/null
 if [[ $policy == delete ]]; then
  printf '%s' "$settings" | grep -E '^[[:space:]]*retention.ms=604800000([[:space:]]|$)' >/dev/null
  printf '%s' "$settings" | grep -E '^[[:space:]]*retention.bytes=1073741824([[:space:]]|$)' >/dev/null
 fi
}
for name in configs offsets status; do
 ensure_topic "legacy.connect.$name" 1 compact
done
for kind in customer product order support_ticket; do
 ensure_topic "legacy.events.$kind" 3 delete --config retention.ms=604800000 --config retention.bytes=1073741824
done
ensure_topic __debezium-heartbeat.legacy-source 1 compact
echo 'Kafka topic contracts verified.'

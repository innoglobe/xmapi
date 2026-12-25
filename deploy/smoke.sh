#!/bin/bash
# Creates and deletes a company in the containers of "make up", like a user with
# a token, and checks that a consumer gets both events.
set -euo pipefail

api=${API_URL:-http://localhost:8080}/v1/companies
token=$(make -s token)

id=$(curl -sSf "$api" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
	-d "{\"name\":\"Smoke $RANDOM\",\"employees\":1,\"registered\":true,\"type\":\"NonProfit\"}" |
	sed -E 's/^\{"id":"([^"]+)".*/\1/')
echo "created company $id"
curl -sSf -X DELETE "$api/$id" -H "Authorization: Bearer $token"
echo "deleted it"

# The consumer ends when nothing new has arrived for 10 seconds.
events=$(docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
	--bootstrap-server kafka:19092 --topic xm.companies.v1 --from-beginning --timeout-ms 10000 2>&1 || true)
for type in created deleted; do
	if ! grep -q "\"type\":\"com.xm.company.$type\",\"subject\":\"$id\"" <<<"$events"; then
		echo "the event \"$type\" is not in Kafka:" >&2
		echo "$events" >&2
		exit 1
	fi
done
echo "Kafka has both events"

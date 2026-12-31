#!/usr/bin/env bash
set -euo pipefail

echo "=== 1. Registering Debezium PostgreSQL Source Connector ==="
curl -s -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data @register-postgres.json
echo ""
sleep 3

echo "=== 2. Checking Connector Status ==="
curl -s http://localhost:8083/connectors/orderflow-postgres-source/status
echo ""

echo "=== 3. Running Live INSERT, UPDATE, and DELETE in PostgreSQL ==="
docker exec -i postgres-cdc psql -U postgres -d orderflow <<'SQL'
INSERT INTO public.orders (order_id, customer_email, amount, status)
VALUES ('ORD-803', 'charlie@example.com', 525.00, 'CREATED');

UPDATE public.orders
SET status = 'SHIPPED', updated_at = NOW()
WHERE order_id = 'ORD-803';

DELETE FROM public.orders
WHERE order_id = 'ORD-802';
SQL

echo "=== 4. Consuming Live CDC Events from orderflow.public.orders ==="
docker exec kafka-cdc /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic orderflow.public.orders \
  --from-beginning \
  --max-messages 6 \
  --timeout-ms 10000 || true

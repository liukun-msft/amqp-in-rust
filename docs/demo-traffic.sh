#!/usr/bin/env bash
set -euo pipefail

# Wait until the local AMQP 1.0 broker is accepting connections on 127.0.0.1:5672
for _ in $(seq 1 50); do
  if (echo >/dev/tcp/127.0.0.1/5672) >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done
sleep 0.4

# Keep a live Topic subscriber connected throughout the demo so View [2] (Flow X-Ray)
# and View [3] (Queues & Topics) display active Connections, Link Credit, and Session Windows.
timeout 18 amqp-in-rust recv --from topic://events >/dev/null 2>&1 &
SUB_PID=$!
sleep 0.4

# Publish initial JSON orders to queue `orders`
for i in 1 2 3 4 5; do
  amqp-in-rust send \
    --to orders \
    --subject order.created \
    --prop env=dev \
    --message "{\"order_id\":10${i},\"amount\":49.99,\"status\":\"paid\"}" >/dev/null 2>&1 || true
  sleep 0.25
done

# Consume 2 orders so `orders` shows both dequeued count and remaining backlog depth
amqp-in-rust recv --from orders --count 2 >/dev/null 2>&1 || true

# Broadcast events to `topic://events` (received live by the background subscriber)
for j in 1 2 3; do
  amqp-in-rust send \
    --to topic://events \
    --subject system.tick \
    --message "{\"event\":\"service-ready\",\"seq\":${j}}" >/dev/null 2>&1 || true
  sleep 0.3
done

# Keep light background traffic flowing while the TUI cycles through views
for k in 6 7 8 9; do
  sleep 1.2
  amqp-in-rust send \
    --to orders \
    --subject order.created \
    --prop env=prod \
    --message "{\"order_id\":10${k},\"amount\":99.50,\"status\":\"confirmed\"}" >/dev/null 2>&1 || true
done

wait "$SUB_PID" 2>/dev/null || true

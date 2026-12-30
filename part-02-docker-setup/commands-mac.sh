# 1. Create project folder
mkdir kafka-local && cd kafka-local

# 2. Create docker compose file and paste the content from below
# https://gist.github.com/DineshGuduru/c6bed205accd22672b05705fec2ddbb1
vi docker-compose.yml

# 3. Start Kafka broker in background
docker compose up -d

# 4. Verify container is running
docker ps

# 5. Check broker logs
docker logs kafka-local

# 6. Verify broker responds to API requests (gold standard)
docker exec kafka-local /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# 7. Create a test topic
docker exec kafka-local /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic test-topic \
  --partitions 1 --replication-factor 1

# 8. List all topics
docker exec kafka-local /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# 9. Publish messages to a topic (Producer)
# INSTRUCTIONS: Type your messages and press Enter to send. 
# TO EXIT: Press Ctrl + C to return to your normal terminal.
docker exec -it kafka-local /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic test-topic

# 10. Initial Consumer Run (Registers Group & Reads Existing Messages)
# INSTRUCTIONS: Open a new terminal window to run this.
# TO EXIT: Press Ctrl + C to stop consuming.
docker exec -it kafka-local /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic test-topic \
  --group my-app-group \
  --from-beginning

# 11. Resume Consuming (Picks Up From Last Committed Offset)
# INSTRUCTIONS: Run this after stopping the consumer in Step 10 and producing new messages.
# TO EXIT: Press Ctrl + C to stop consuming.
docker exec -it kafka-local /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic test-topic \
  --group my-app-group

# 12. Check Consumer Group Progress & Lag
docker exec -it kafka-local /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group my-app-group

# 13. Reset Consumer Group Offsets to Latest (Skip Unread Messages)
docker exec -it kafka-local /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group my-app-group \
  --topic test-topic \
  --reset-offsets --to-latest --execute

# 14. Stop and clean up (keeps data)
docker compose down

# 15. Stop and wipe all data (clean slate)
docker compose down -v
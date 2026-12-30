# =====================================================================
# Apache Kafka Local Development Setup Script (Windows / PowerShell)
# Target: KRaft Mode (No Zookeeper required)
# =====================================================================

# 1. Create project folder and navigate inside
mkdir kafka-local
cd kafka-local

# 2. Create docker compose file and paste the content from below
# https://gist.github.com/DineshGuduru/c6bed205accd22672b05705fec2ddbb1
vi docker-compose.yml

# If you face issues with usign the vi editor use one of the below or you can also create the file manually in the kafka-local directory
# VS Code: code docker-compose.yml
# Notepad: notepad docker-compose.yml

# ---------------------------------------------------------------------
# BEFORE RUNNING DOCKER COMPOSE:
# Ensure your docker-compose.yml file is saved inside 'kafka-local' directory.
# ---------------------------------------------------------------------

# 3. Start the Kafka broker container in the background (detached mode)
docker compose up -d

# 4. Verify that the container is up and running successfully
docker ps

# 5. Check container startup logs to ensure KRaft controller is ready
docker logs kafka-local

# 6. Verify that the broker responds to API requests (Gold Standard Check)
docker exec kafka-local kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# 7. Create a test topic for verification
docker exec kafka-local kafka-topics.sh --bootstrap-server localhost:9092 --create --topic test-topic --partitions 1 --replication-factor 1

# 8. List all active topics to confirm the creation went through
docker exec kafka-local kafka-topics.sh --bootstrap-server localhost:9092 --list

# =====================================================================
# CLEANUP COMMANDS (Use when finished or resetting)
# =====================================================================

# 9. Stop the container and keep your data volumes intact
docker compose down

# 10. Stop the container and wipe all data volumes for a total clean slate
docker compose down -v


# =====================================================================
# TROUBLESHOOTING NOTES: PORT 9092 ALREADY IN USE
# =====================================================================
# If Windows throws an error stating that port 9092 is already allocated 
# by another process or a lingering Hyper-V/WSL instance, you can identify 
# and terminate the conflicting process using the following commands:
#
# Check what process is using port 9092:
#   Get-NetProcess -Id (Get-NetTCPConnection -LocalPort 9092).OwningProcess
#
# Force-stop or kill the conflicting process ID (replace <PID> with the number):
#   Stop-Process -Id <PID> -Force
#
# Alternatively, clear out any old lingering Docker containers:
#   docker rm -f kafka-local
# =====================================================================
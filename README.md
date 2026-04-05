# big-data-assignment2

# How to run
## Step 1: Install prerequisites
- Docker
- Docker compose
## Step 2: Run the command
```bash
# Start all services
docker compose up -d

# Access the master node
docker exec -it cluster-master bash

# Inside the container, run the complete workflow
./app.sh
```

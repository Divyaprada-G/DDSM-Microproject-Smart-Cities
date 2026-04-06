# Fault-Tolerant Geo-Distributed Traffic Data Management System

This project simulates a highly scalable, geo-distributed traffic data management infrastructure for Indian Smart Cities. It uses a modern microservices architecture with Spring Boot, Kafka, Redis, and Docker.

## Architecture & Components

- **Producer Service:** Simulates 10,000+ vehicles generating real-time traffic data, heavily favoring the Karnataka/Bengaluru region.
- **Ingestion Service:** Entry point for traffic data. Validates and pushes events into the `traffic-events` Kafka topic.
- **Storage Nodes:** Regional storage containers (`server-blr`, `server-del`, `server-mum`). Consumes from Kafka based on the specified region and stores JSON chunks.
- **Replication Manager:** Reads replication queues from the primary node and propagates records across regions (BLR -> DEL -> MUM) for fault tolerance.
- **Fault Detector:** Acts as a central health monitor. All nodes send a heartbeat every 5s. Triggers failures and aids failover routing.
- **Analytics Engine:** Processes the Kafka stream to build live real-time trends for state-wise statistics and congestion levels.
- **API Gateway:** Centralized Gateway exposing REST APIs and WebSockets. Uses Redis to cache expensive DB lookups and handles dynamic failover when a region goes offline.
- **Frontend / UI:** Connects via REST/Websockets to monitor the entire system on a React Leaflet map.

## Project Structure
```text
backend/
  ├── common-models/       (Shared POJOs)
  ├── producer-service/    (Generates data)
  ├── ingestion-service/   (Kafka Publisher)
  ├── storage-node/        (Local DB writer & heartbeats)
  ├── replication-manager/ (Propagates data)
  ├── fault-detector/      (Health monitor)
  ├── analytics-engine/    (Insights engine)
  ├── api-gateway/         (REST API + WebSockets + Failover)
docker-compose.yml
```

## How to Run

1. Open a terminal in the root directory.
2. Build and run containers using Docker Compose.

```bash
docker-compose up -d --build
```

Wait around 1-2 minutes for Kafka, Zookeeper, and Redis to become fully healthy before the Spring Boot microservices start processing events.

## API Documentation & Examples

Base URL: `http://localhost:8080`

### 1. Dashboard Overview
**GET /api/dashboard/overview**
Returns metrics for dashboard summary cards.
```json
{
  "activeServers": 3,
  "failures": 0,
  "systemHealth": "100%",
  "alerts": "All Systems Normal",
  "trafficLoad": 10540
}
```

### 2. Live Traffic WebSocket
**WS ws://localhost:8080/live-updates**
Topic: `/topic/traffic`
Streams live data for React Map.
```json
{
  "eventId": "123e4567-e89b-12d3...",
  "vehicleId": "KA-01-4456",
  "state": "Karnataka",
  "city": "Bengaluru",
  "latitude": 12.9716,
  "longitude": 77.5946,
  "speed": 45,
  "congestionLevel": 35,
  "timestamp": 1709230584
}
```

### 3. Server Status
**GET /api/servers/status**
```json
[
  {
    "serverName": "server-blr",
    "region": "SOUTH",
    "status": "ACTIVE",
    "lastHeartbeat": 1709230584
  }
]
```

### 4. Fetch Active Faults
**GET /api/faults**

### 5. State Data (with Failover)
**GET /api/traffic/state/{state}**
Fetches state data. If the regional server goes down, the Gateway automatically reroutes the request.

## Testing & Failure Simulation

### Simulate a Server Crash
Kill the Bengaluru Server (Primary):
```bash
docker stop server-blr
```

**Expected Behavior:**
1. The `fault-detector` will notice a missing heartbeat.
2. `server-blr` status will change to `FAILED`.
3. The Dashboard API (`GET /api/dashboard/overview`) will drop System Health and raise "Server Down! Tracking Failover" alert.
4. Calling `GET /api/traffic/state/Karnataka` will now silently reroute via `server-del`.

### Logs Example Showing Failover

Check the API Gateway logs to observe the dynamic failover kick in:
```bash
docker logs -f api-gateway
```

*Sample Log Output:*
```text
WARN 1 --- [nio-8080-exec-1] c.d.api.controller.GatewayController   : Failed to fetch state data from http://server-blr:8080 - failover initiating...
INFO 1 --- [nio-8080-exec-1] c.d.api.controller.GatewayController   : Successfully fetched data from fallback server: server-del
```

Check the Fault Detector logs to see the tracker declare a failure:
```bash
docker logs -f fault-detector
```
*Sample Log Output:*
```text
WARN 1 --- [   scheduling-1] c.d.f.service.HealthMonitorService     : Server server-blr has FAILED (heartbeat timeout). Failover should be triggered.
```

### Recover the Server
Start it back up:
```bash
docker start server-blr
```

*Sample Recover Output:*
```text
INFO 1 --- [   scheduling-1] c.d.f.service.HealthMonitorService     : Server server-blr has RECOVERED.
```


Project Output:-

<img width="1610" height="963" alt="Screenshot 2026-04-06 152017" src="https://github.com/user-attachments/assets/4b662a73-8b0f-4a9f-85e0-8540ecff3c36" />


<img width="1432" height="927" alt="Screenshot 2026-04-06 152023" src="https://github.com/user-attachments/assets/5d4d50b7-3093-41c8-b873-4f19e0ee1540" />


<img width="1919" height="908" alt="Screenshot 2026-04-06 152112" src="https://github.com/user-attachments/assets/d7489bec-b187-418f-b163-a69a08967b95" />


<img width="1916" height="837" alt="Screenshot 2026-04-06 152120" src="https://github.com/user-attachments/assets/9a993e67-e991-4ef8-a1f4-45093af954d2" />


<img width="1918" height="883" alt="Screenshot 2026-04-06 152126" src="https://github.com/user-attachments/assets/6e6b73ad-20d0-46e5-a9ba-1f491eac61f7" />


<img width="1919" height="864" alt="Screenshot 2026-04-06 152133" src="https://github.com/user-attachments/assets/ec66a2eb-8c84-41d6-9b30-bce4ae065f3e" />


<img width="1893" height="953" alt="Screenshot 2026-04-06 152140" src="https://github.com/user-attachments/assets/42c3ebe4-02f6-4195-8613-68688620b678" />


<img width="1879" height="950" alt="Screenshot 2026-04-06 152147" src="https://github.com/user-attachments/assets/1b261b2e-73de-4ee2-9d53-9852fd436f14" />



<img width="1919" height="976" alt="Screenshot 2026-04-06 152156" src="https://github.com/user-attachments/assets/9faec28d-47e3-4e2f-92dd-eb36346e9cb5" />



<img width="1894" height="972" alt="Screenshot 2026-04-06 152202" src="https://github.com/user-attachments/assets/15db9361-7251-43e7-9193-5f362e0b332f" />


<img width="1889" height="983" alt="Screenshot 2026-04-06 152209" src="https://github.com/user-attachments/assets/3aefaea1-8b62-4dcb-a2ee-ab46b075a592" />


<img width="1919" height="977" alt="Screenshot 2026-04-06 152215" src="https://github.com/user-attachments/assets/0f9d8352-e1da-4d9d-b129-4898bfba3786" />


<img width="1919" height="956" alt="Screenshot 2026-04-06 152226" src="https://github.com/user-attachments/assets/f01a181a-1676-4507-b70f-03bcedcb9920" />


<img width="1917" height="986" alt="Screenshot 2026-04-06 152237" src="https://github.com/user-attachments/assets/0093d6da-118a-4523-8228-4269f24f4cb8" />
































































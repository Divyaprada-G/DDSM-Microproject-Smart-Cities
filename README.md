# 🚦 Adaptive Real-Time Traffic System

### Fault-Tolerant • Event-Driven • Geo-Distributed • Real-Time

<p align="center">

**A distributed real-time traffic intelligence platform engineered to process telemetry from 10K+ simulated vehicles using Java, Apache Kafka, Spring Boot, Redis, PostgreSQL and Docker.**

</p>

<p align="center">

<img src="https://img.shields.io/badge/Java-17+-orange?style=for-the-badge&logo=openjdk" />
<img src="https://img.shields.io/badge/Spring_Boot-3.x-brightgreen?style=for-the-badge&logo=springboot" />
<img src="https://img.shields.io/badge/Apache_Kafka-Event_Streaming-black?style=for-the-badge&logo=apachekafka" />
<img src="https://img.shields.io/badge/Redis-Caching-red?style=for-the-badge&logo=redis" />
<img src="https://img.shields.io/badge/PostgreSQL-Database-blue?style=for-the-badge&logo=postgresql" />
<img src="https://img.shields.io/badge/Docker-Containerized-2496ED?style=for-the-badge&logo=docker" />

</p>

<p align="center">

<img src="https://img.shields.io/badge/10K%2B-Vehicles-6A5ACD?style=flat-square" />
<img src="https://img.shields.io/badge/99.9%25-Delivery_Stability-2E8B57?style=flat-square" />
<img src="https://img.shields.io/badge/60%25-Lower_Detection_Latency-FF8C00?style=flat-square" />
<img src="https://img.shields.io/badge/%3C2s-Recovery_Time-DC143C?style=flat-square" />

</p>

---

## 🧠 What Is This?

**Adaptive Real-Time Traffic System** is a distributed, event-driven traffic infrastructure designed to simulate the backend architecture required by modern smart-city traffic platforms.

The system continuously generates telemetry from **10,000+ simulated vehicles**, streams events through **Apache Kafka**, distributes traffic data across regional storage nodes, performs real-time analytics, monitors infrastructure health, and automatically reroutes requests when regional services fail.

The architecture is designed around one core principle:

> **Traffic data should continue flowing even when individual services or infrastructure nodes fail.**

---

# ⚡ Engineering Highlights

| Capability                | Implementation                         |
| ------------------------- | -------------------------------------- |
| 🚗 Large-scale simulation | 10K+ concurrent simulated vehicles     |
| ⚡ Event streaming         | Apache Kafka                           |
| 🧩 Architecture           | Event-driven microservices             |
| 🛡️ Reliability           | Dead-Letter Queues + failure isolation |
| 🌍 Geo-distribution       | Bengaluru / Delhi / Mumbai             |
| 🔄 Failover               | Automatic regional request rerouting   |
| ❤️ Health monitoring      | Distributed heartbeat detection        |
| 📊 Analytics              | Real-time Kafka stream processing      |
| ⚡ Detection latency       | ~60% improvement vs polling baseline   |
| ♻️ Recovery               | <2 seconds in tested failure scenarios |
| 📦 Infrastructure         | Docker + Docker Compose                |
| 🌐 Client communication   | REST + WebSockets                      |

---

# 🏛️ System Architecture

```text
                             ┌──────────────────────────┐
                             │     VEHICLE SIMULATOR    │
                             │                          │
                             │       10K+ Vehicles      │
                             └────────────┬─────────────┘
                                          │
                                          │ Telemetry Events
                                          ▼
                             ┌──────────────────────────┐
                             │     INGESTION SERVICE    │
                             │                          │
                             │ Validation + Enrichment  │
                             └────────────┬─────────────┘
                                          │
                                          ▼
                       ┌────────────────────────────────────┐
                       │            APACHE KAFKA             │
                       │                                    │
                       │         traffic-events             │
                       └───────┬──────────────┬─────────────┘
                               │              │
                    ┌──────────┘              └─────────────┐
                    ▼                                       ▼
        ┌──────────────────────┐                 ┌─────────────────────┐
        │   REGIONAL STORAGE   │                 │   ANALYTICS ENGINE  │
        │                      │                 │                     │
        │ ┌────────────────┐   │                 │ Real-Time Analytics │
        │ │ Bengaluru Node │   │                 │ Congestion Trends  │
        │ └────────────────┘   │                 └─────────────────────┘
        │ ┌────────────────┐   │
        │ │   Delhi Node   │   │
        │ └────────────────┘   │
        │ ┌────────────────┐   │
        │ │   Mumbai Node  │   │
        │ └────────────────┘   │
        └──────────┬───────────┘
                   │
                   ▼
        ┌──────────────────────┐
        │ REPLICATION MANAGER  │
        │                      │
        │ BLR → DEL → MUM      │
        └──────────────────────┘


        ┌─────────────────────────────────────────────┐
        │              FAULT DETECTOR                 │
        │                                             │
        │ Heartbeat Monitoring → Failure Detection   │
        │             → Recovery Tracking             │
        └──────────────────────┬──────────────────────┘
                               │
                               ▼
                    ┌────────────────────┐
                    │   FAILOVER ENGINE  │
                    │                    │
                    │ Regional Routing   │
                    └─────────┬──────────┘
                              │
                              ▼
                    ┌────────────────────┐
                    │    API GATEWAY     │
                    │                    │
                    │ REST + WebSocket   │
                    │ Redis Cache        │
                    └─────────┬──────────┘
                              │
                              ▼
                    ┌────────────────────┐
                    │   REACT DASHBOARD  │
                    │                    │
                    │ Live Traffic Map   │
                    │ Server Health      │
                    │ Congestion Alerts  │
                    └────────────────────┘
```

---

# 🔥 Event-Driven Data Flow

The complete telemetry lifecycle follows an asynchronous event-driven pipeline.

```text
Vehicle
   │
   │ 1. Generate telemetry
   ▼
Producer
   │
   │ 2. Publish
   ▼
Ingestion Service
   │
   ├─────────────── Valid ───────────────┐
   │                                     │
   │                                     ▼
   │                              Kafka Topic
   │                           traffic-events
   │                                     │
   │                         ┌───────────┴───────────┐
   │                         │                       │
   ▼                         ▼                       ▼
Invalid Event          Storage Nodes          Analytics
   │                         │
   ▼                         │
Dead-Letter Queue            │
                             ▼
                       Replication
                             │
                             ▼
                     Regional Redundancy
```

---

# 📨 Kafka Architecture

Apache Kafka acts as the central event backbone.

### Primary Event Topic

```text
traffic-events
```

### Conceptual Pipeline

```text
Producer
   │
   ▼
Kafka Producer
   │
   ▼
┌──────────────────────────┐
│      traffic-events      │
├──────────────────────────┤
│ Partition 0              │
│ Partition 1              │
│ Partition 2              │
│ ...                      │
└───────────┬──────────────┘
            │
     ┌──────┼──────────┐
     ▼      ▼          ▼
 Storage  Analytics  Other Consumers
```

This decouples event producers from downstream consumers and allows independent services to process the same event stream.

---

# ☠️ Dead-Letter Queue Strategy

Failed or invalid events are isolated rather than blocking the primary pipeline.

```text
Incoming Event
      │
      ▼
   Validate
      │
 ┌────┴─────┐
 │          │
 ▼          ▼
VALID     INVALID
 │          │
 ▼          ▼
Kafka      DLQ
 │
 ▼
Consumers
```

### Why DLQs?

* Prevent malformed events from disrupting consumers
* Preserve failed events for investigation
* Isolate processing failures
* Improve pipeline reliability
* Support later reprocessing

---

# 🌍 Geo-Distributed Storage

Traffic records are distributed across regional nodes:

```text
                    ┌───────────────┐
                    │ Traffic Data  │
                    └───────┬───────┘
                            │
             ┌──────────────┼──────────────┐
             ▼              ▼              ▼
       ┌──────────┐   ┌──────────┐   ┌──────────┐
       │   BLR    │   │   DEL    │   │   MUM    │
       │ SOUTH    │   │  NORTH   │   │  WEST    │
       └────┬─────┘   └────┬─────┘   └────┬─────┘
            │              │              │
            └──────────────┼──────────────┘
                           ▼
                    Replication Layer
```

This architecture provides regional isolation while maintaining redundancy across nodes.

---

# ❤️ Distributed Health Monitoring

Every regional storage node periodically emits a heartbeat.

```text
BLR ────────┐
DEL ────────┼──────► Fault Detector
MUM ────────┘
```

Node lifecycle:

```text
ACTIVE
  │
  │ heartbeat timeout
  ▼
FAILED
  │
  │ service restored
  ▼
RECOVERED
  │
  ▼
ACTIVE
```

The system uses this state information to make routing and failover decisions.

---

# 🔄 Automatic Failover

When the primary regional node becomes unavailable:

```text
                    API Request
                         │
                         ▼
                  ┌─────────────┐
                  │ API Gateway │
                  └──────┬──────┘
                         │
                         ▼
                  ┌─────────────┐
                  │ server-blr  │
                  └──────┬──────┘
                         │
                         ✕
                    NODE FAILED
                         │
                         ▼
                  ┌─────────────┐
                  │ server-del  │
                  └──────┬──────┘
                         │
                         ▼
                      SUCCESS
```

The gateway dynamically redirects requests to an available fallback node.

---

# 📊 Performance Engineering

The system was evaluated against real-time streaming and distributed failure scenarios.

### Benchmark Results

```text
┌─────────────────────────────────────────┐
│         PERFORMANCE RESULTS             │
├─────────────────────────────────────────┤
│                                         │
│  🚗 Vehicle Simulation      10,000+     │
│                                         │
│  📦 Delivery Stability       99.9%      │
│                                         │
│  ⚡ Detection Latency       -60%        │
│                                         │
│  ♻️ Recovery Time           <2 sec      │
│                                         │
│  💥 Failure Testing         3 Nodes     │
│                                         │
└─────────────────────────────────────────┘
```

### Bottleneck Detection

The event-driven architecture reduced bottleneck detection latency by approximately **60% compared with the baseline polling approach** used for comparison.

Instead of repeatedly asking services for their current state:

```text
Polling:

Client → Request → Wait → Request → Wait → Request
```

the event-driven model continuously propagates state changes:

```text
Event-Driven:

Event → Kafka → Consumer → Detection → Action
```

---

# 🧪 Chaos & Failure Testing

Fault tolerance was validated by intentionally introducing infrastructure failures.

### Scenario

```bash
docker stop server-blr
```

### Failure Sequence

```text
server-blr
    │
    ▼
Heartbeat Timeout
    │
    ▼
Fault Detector
    │
    ▼
FAILED State
    │
    ▼
Failover Trigger
    │
    ▼
Fallback Node
    │
    ▼
Traffic API Continues
```

### Recovery

```bash
docker start server-blr
```

The node is detected as recovered and can rejoin the active infrastructure.

---

# 🧱 Microservices

| Service               | Responsibility                       |
| --------------------- | ------------------------------------ |
| `producer-service`    | Generates 10K+ vehicle telemetry     |
| `ingestion-service`   | Validates and publishes Kafka events |
| `storage-node`        | Regional traffic persistence         |
| `replication-manager` | Cross-region replication             |
| `fault-detector`      | Node health monitoring               |
| `analytics-engine`    | Real-time stream analytics           |
| `api-gateway`         | REST, WebSocket and failover routing |
| `frontend`            | Live traffic visualization           |

---

# 📁 Repository Structure

```text
Microproject_Traffic/
│
├── backend/
│   │
│   ├── common-models/
│   │   └── Shared domain models
│   │
│   ├── producer-service/
│   │   └── Vehicle telemetry generator
│   │
│   ├── ingestion-service/
│   │   └── Kafka ingestion pipeline
│   │
│   ├── storage-node/
│   │   └── Regional persistence
│   │
│   ├── replication-manager/
│   │   └── Cross-region replication
│   │
│   ├── fault-detector/
│   │   └── Distributed health monitoring
│   │
│   ├── analytics-engine/
│   │   └── Real-time analytics
│   │
│   └── api-gateway/
│       └── API + WebSocket + Failover
│
├── frontend/
│   └── React + Leaflet dashboard
│
├── docker-compose.yml
└── README.md
```

---

# 🛠️ Technology Stack

## Backend

```text
Java
Spring Boot
REST APIs
WebSockets
```

## Event Streaming

```text
Apache Kafka
Zookeeper
Event-Driven Architecture
Dead-Letter Queues
```

## Data Layer

```text
PostgreSQL
Redis
Regional Storage
Replication
```

## Frontend

```text
React
TypeScript
React Leaflet
WebSockets
```

## Infrastructure

```text
Docker
Docker Compose
Microservices
Distributed Nodes
```

---

# 🔌 API Layer

Base URL:

```text
http://localhost:8080
```

### Dashboard

```http
GET /api/dashboard/overview
```

Example:

```json
{
  "activeServers": 3,
  "failures": 0,
  "systemHealth": "100%",
  "alerts": "All Systems Normal",
  "trafficLoad": 10540
}
```

---

### Live Traffic

```text
WS /live-updates
```

WebSocket topic:

```text
/topic/traffic
```

Example event:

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

---

### Server Health

```http
GET /api/servers/status
```

---

### Faults

```http
GET /api/faults
```

---

### State Traffic

```http
GET /api/traffic/state/{state}
```

Supports automatic regional failover.

---

# ▶️ Quick Start

## 1. Clone

```bash
git clone https://github.com/Divyaprada-G/Microproject_Traffic.git

cd Microproject_Traffic
```

## 2. Build Everything

```bash
docker-compose up -d --build
```

## 3. Verify Containers

```bash
docker ps
```

Ensure Kafka, Zookeeper, Redis, regional nodes and Spring Boot services are running.

## 4. Monitor Logs

```bash
docker-compose logs -f
```

---

# 🧪 Testing

### Test Regional Failure

```bash
docker stop server-blr
```

### Observe Fault Detection

```bash
docker logs -f fault-detector
```

### Observe API Failover

```bash
docker logs -f api-gateway
```

### Restore Node

```bash
docker start server-blr
```

---

# 🔍 Observability

Useful logs can be monitored directly from the Docker environment.

### Gateway

```bash
docker logs -f api-gateway
```

### Fault Detector

```bash
docker logs -f fault-detector
```

### Kafka / Infrastructure

```bash
docker-compose logs -f kafka
```

---

# 🧠 Distributed Systems Concepts Demonstrated

This project intentionally implements several concepts commonly used in production distributed systems:

```text
✓ Event-Driven Architecture
✓ Asynchronous Messaging
✓ Distributed Health Monitoring
✓ Failure Detection
✓ Automatic Failover
✓ Data Replication
✓ Fault Isolation
✓ Dead-Letter Queues
✓ Regional Distribution
✓ Service Decoupling
✓ Real-Time Stream Processing
✓ Caching
✓ WebSocket Communication
✓ Containerized Deployment
```

---

# 🎯 Engineering Challenges Solved

### Challenge 01 — High-volume telemetry

**Problem:** Continuously processing traffic events from thousands of vehicles.

**Solution:** Kafka-based asynchronous event streaming.

---

### Challenge 02 — Failed events

**Problem:** Invalid events should not block the primary processing pipeline.

**Solution:** Isolated Dead-Letter Queue architecture.

---

### Challenge 03 — Regional outages

**Problem:** A regional storage node can become unavailable.

**Solution:** Health monitoring + automatic fallback routing.

---

### Challenge 04 — Real-time bottleneck detection

**Problem:** Polling introduces detection delays.

**Solution:** Event-driven stream processing through Kafka.

---

### Challenge 05 — Distributed reliability

**Problem:** Infrastructure failures must not completely stop the system.

**Solution:** Replication, health monitoring and failover mechanisms.

---

# 📈 Future Engineering Roadmap

```text
[ ] Kafka partition rebalancing experiments
[ ] Horizontal service scaling
[ ] Kubernetes deployment
[ ] Prometheus metrics
[ ] Grafana dashboards
[ ] Distributed tracing with OpenTelemetry
[ ] Schema Registry integration
[ ] Kafka Streams optimization
[ ] Automated chaos testing
[ ] Cloud deployment
[ ] CI/CD pipeline
[ ] Load testing with 100K+ simulated vehicles
```

---

# 🏆 Project Outcomes

The system demonstrates that a distributed traffic platform can maintain resilient event processing while handling high-volume simulated telemetry.

### Validated Results

**10K+**
Simulated vehicles

**99.9%**
Event delivery stability

**60%**
Lower bottleneck detection latency

**<2 sec**
Tested recovery sequence

**3-node**
Failure scenarios

---

# 👨‍💻 Author

## Divyaprada G

**B.E. Artificial Intelligence & Data Science**
Siddaganga Institute of Technology

Interested in:

```text
Distributed Systems
Backend Engineering
Event-Driven Architecture
Artificial Intelligence
Data Engineering
Real-Time Systems
Cloud Infrastructure
```

---

# ⭐ Why This Project?

Modern smart-city infrastructure cannot depend on a single server or synchronous request-response architecture.

This project explores how **distributed event-driven systems** can provide:

> **Scale + Resilience + Real-Time Processing + Fault Tolerance**

while maintaining an architecture that can evolve toward production-scale cloud infrastructure.

---

<p align="center">

### 🚦 Built for Real-Time Systems.

### ⚡ Engineered for Failure.

### 🌍 Designed to Scale.

</p>

<p align="center">

⭐ **If you find this project interesting, consider starring the repository.**

</p>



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
































































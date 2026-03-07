# Kafka KRaft Lab – Event-Driven Microservices Architecture

## Architecture

```
Client (Postman)
       ↓
API Gateway  :8080
       ↓
Order Service :8081  ──publishes──▶  Kafka (KRaft) :9092
                                            │
                              ┌─────────────┴──────────────┐
                              ▼                            ▼
                   Inventory Service :8082     Billing Service :8083
                   (consumes event –           (consumes event –
                    updates stock)              generates invoice)
```

## Services

| Service           | Port | Role                          |
| ----------------- | ---- | ----------------------------- |
| API Gateway       | 8080 | Routes `/orders/**` to Order  |
| Order Service     | 8081 | REST API + Kafka Producer     |
| Inventory Service | 8082 | Kafka Consumer – stock update |
| Billing Service   | 8083 | Kafka Consumer – invoice gen  |
| Kafka (KRaft)     | 9092 | Message broker (no ZooKeeper) |
| Kafka UI          | 8088 | Web UI for Kafka inspection   |

## Prerequisites

- **Java 17** and **Maven 3.8+** installed
- **Docker Desktop** running

## Build & Run

### Step 1 – Build all JARs

```bash
cd kafka-lab

# Build each service
cd order-service     && mvn clean package -DskipTests && cd ..
cd inventory-service && mvn clean package -DskipTests && cd ..
cd billing-service   && mvn clean package -DskipTests && cd ..
cd api-gateway       && mvn clean package -DskipTests && cd ..
```

### Step 2 – Start everything with Docker Compose

```bash
docker-compose up --build
```

This starts Kafka (KRaft), all 4 services, and the Kafka UI.

### Step 3 – Test with Postman

**POST** `http://localhost:8080/orders`

```json
{
  "orderId": "ORD-1001",
  "item": "Laptop",
  "quantity": 1
}
```

**Expected response:**

```
Order Created & Event Published: ORD-1001
```

**Expected logs:**

_Order Service_

```
Order created and event published to topic 'order-topic': {"orderId":"ORD-1001","item":"Laptop","quantity":1}
```

_Inventory Service_

```
=== [Inventory Service] OrderCreated event received ===
  Order ID : ORD-1001
  Item     : Laptop
  Quantity : 1
  ACTION   : Reducing stock by 1 unit(s) for 'Laptop'
  STATUS   : Stock updated successfully
```

_Billing Service_

```
=== [Billing Service] OrderCreated event received ===
  Order ID : ORD-1001
  Item     : Laptop
  Quantity : 1
  ACTION   : Generating invoice for order 'ORD-1001'
  INVOICE  : INV-ORD-1001 generated for 1 x 'Laptop'
  STATUS   : Invoice created successfully
```

## Inspect Kafka Topics

Open Kafka UI at **http://localhost:8088** and inspect the `order-topic`.

## Stop

```bash
docker-compose down
```

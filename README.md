# Node.js Microservices E-Commerce Project (gRPC, REST, GraphQL, Kafka 4 KRaft, SQLite)

This project implements a decentralized E-Commerce microservices architecture built with **Node.js (TypeScript)**. It highlights modern system engineering patterns: **gRPC** for synchronous internal calls, **REST/GraphQL** for external gateways, **Apache Kafka 4 (KRaft)** for asynchronous transaction choreography (Saga Pattern), and **independent embedded SQLite databases** for storage.

---

## 1. System Architecture

```text
       [ Client / Test Tool ]
                 |
        (REST / GraphQL)
                 v
           [ API Gateway ]  (Port 3000)
                 |
           (gRPC clients)
        /        |        \
       v         v         v
 [User Svc] [Product Svc] [Order Svc]
(Port 50051)(Port 50052) (Port 50053)
    |            |            |
 [user.db]  [product.db]  [order.db]
 (SQLite)     (SQLite)     (SQLite)
        \        |        /
       (Kafka 4.0 Event Broker)
```

---

## 2. Topic Topology & Port Summary

*   **API Gateway**: `http://localhost:3000` (REST: `/api`, GraphQL: `/graphql`)
*   **User Service**: `localhost:50051` (gRPC)
*   **Product Service**: `localhost:50052` (gRPC)
*   **Order Service**: `localhost:50053` (gRPC)
*   **Kafka Broker**: `localhost:9092` (No Zookeeper container needed; running in KRaft mode)

### Kafka Topics Used
*   `order-created`: Emitted when an order is first registered in `PENDING` state.
*   `payment-completed` / `payment-failed`: Emitted by User Service after checking wallet balance.
*   `inventory-reserved` / `inventory-failed`: Emitted by Product Service after checking stock availability.
*   `compensation-refund`: Reverts wallet deduction if the order fails.
*   `compensation-restock`: Reverts reserved product stock if the order fails.

---

## 3. Getting Started

### Prerequisites
*   Node.js (v18+)
*   Docker & Docker Compose

### 1. Start Apache Kafka 4
Run the official Apache Kafka Docker image in KRaft mode:
```bash
docker compose up -d
```

### 2. Install Dependencies
Install packages at the root workspace:
```bash
npm install
```

### 3. Start the Microservices
Start the API Gateway and the 3 microservices concurrently in development mode:
```bash
npm run dev
```

---

## 4. Testing & Verification

We have provided a fully automated end-to-end integration test script `test-endpoints.mjs` that creates success and failure Saga checkout flows and verifies correctness using node assertions.

With the dev server running, execute:
```bash
node test-endpoints.mjs
```

### Manual API Interaction Examples

#### REST CRUD Endpoints
*   **Get Users**: `GET http://localhost:3000/api/users`
*   **Create Product**:
    ```bash
    curl -X POST http://localhost:3000/api/products \
      -H "Content-Type: application/json" \
      -d '{"name": "Developer Headset", "price": 120.00, "stock": 25}'
    ```
*   **Place Order**:
    ```bash
    curl -X POST http://localhost:3000/api/orders \
      -H "Content-Type: application/json" \
      -d '{"userId": "usr_1", "productId": "prd_1", "quantity": 1}'
    ```

#### GraphQL Queries / Mutations
Access the GraphQL Playground at `http://localhost:3000/graphql`.

*   **Query**:
    ```graphql
    query {
      users {
        id
        name
        balance
      }
      products {
        id
        name
        stock
      }
    }
    ```
*   **Mutation**:
    ```graphql
    mutation {
      createOrder(userId: "usr_1", productId: "prd_1", quantity: 5) {
        id
        totalPrice
        status
      }
    }
    ```

### 5. Testing with Postman
A pre-configured Postman collection is provided at the root of the project:
*   [gateway_postman_collection.json](file:///home/sary/Grpc%20&%20Kafka/gateway_postman_collection.json)

**To import and use it:**
1. Open Postman.
2. Click **Import** at the top-left panel.
3. Drag and drop the `gateway_postman_collection.json` file.
4. You will see a new collection named **Microservices API Gateway** containing folders for **REST API** and **GraphQL API** with all the standard queries, mutations, and CRUD tests pre-loaded.

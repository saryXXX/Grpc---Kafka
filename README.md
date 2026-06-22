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

We have provided automated scripts for both Linux/macOS and Windows to handle environment verification, library installation, database seeding, Kafka startup, and launching the services.

### Installation
Choose the script corresponding to your operating system:
* **Linux / macOS**:
  ```bash
  ./install.sh
  ```
* **Windows**:
  ```cmd
  install.bat
  ```
This will verify prerequisites (Node.js, Docker), install the monorepo dependencies (`npm install`), seed the local SQLite databases (`npm run seed`), and pre-pull the required Apache Kafka Docker images.

### Running the Services
Start the event broker and all microservices concurrently:
* **Linux / macOS**:
  ```bash
  ./start.sh
  ```
* **Windows**:
  ```cmd
  start.bat
  ```
This script ensures Docker is running, starts the Kafka KRaft event broker, waits for it to initialize, and launches the API Gateway and downstream microservices concurrently.


### 4. Run & Access the Frontend (Developer Dashboard)
The frontend user interface (API Gateway Dashboard & Saga Orchestrator Console) is served directly by the **API Gateway** as static files. There is no separate `frontend` directory.

To start the API Gateway and serve the dashboard, you have two options:
* **Start everything concurrently (Recommended)**:
  ```bash
  npm run dev
  ```
* **Start only the API Gateway**:
  ```bash
  npm run dev -w gateway
  ```

Once the gateway is running, open your web browser and navigate to the custom dashboard:
```text
http://localhost:3000
```

> [!IMPORTANT]
> **Interactive Architecture Graph & Saga Console:**
> To access the interactive topology graph showing the full microservices architecture, communication links (gRPC, HTTP, Kafka), and real-time Saga execution flows, click on the **Architecture** tab on the dashboard's top navigation bar.

The dashboard includes:
* **Architecture / Saga Visualizer**: Real-time visual graph mapping out requests, events, and service topology (click the **Architecture** tab).
* **REST API Client**: Send REST requests (GET, POST, PUT, DELETE) with pre-loaded templates.
* **GraphQL Client**: Build and execute queries and mutations.
* **gRPC Client**: Invoke RPCs directly on downstream services and view service `.proto` files.
* **SQLite Database Monitor**: View live table data for `users`, `products`, and `orders`.

---

## 4. Testing & Verification

### 1. Developer Dashboard & API Testing Console (Web UI)
The easiest way to interactively test the REST, GraphQL, and gRPC APIs, watch the Saga workflow in real time, and monitor database state is by using the custom Developer Dashboard.

With the API Gateway running, open your web browser and navigate to:
```text
http://localhost:3000
```

Inside this dashboard, you can:
* Use the **REST API** tab with preloaded templates (listing users, creating products, placing orders, triggering rollbacks) and click **Send**.
* Use the **GraphQL Endpoint** tab to execute queries and mutations.
* Use the **gRPC Client** tab to invoke RPCs directly on downstream services.
* Watch the live **Saga Flow Visualizer** and **SQLite Database Monitor** to see updates in real time.

---

### 2. Automated Integration Tests
We have provided a fully automated end-to-end integration test script `test-endpoints.mjs` that creates success and failure Saga checkout flows and verifies correctness using node assertions.

With the dev server running, execute:
```bash
node test-endpoints.mjs
```

---

### 3. Manual API Interaction Examples (CLI)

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
You can execute GraphQL operations in the **GraphQL tab** of the Developer Dashboard (`http://localhost:3000`) or open the raw Apollo Playground at:
```text
http://localhost:3000/graphql
```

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

# Microservices E-Commerce Application: Comprehensive Technical Breakdown

This document provides an exhaustive, step-by-step breakdown of the architecture, folder structure, service designs, data workflows, and event choreography rules of the **Node.js, gRPC, GraphQL, REST, Kafka (KRaft), and SQLite** E-Commerce microservices application.

---

## 1. System Architecture Overview

The system is designed around a decentralized, event-driven microservices architecture. It contains **three core business microservices**, an **API Gateway**, an **Apache Kafka Event Broker**, and **three isolated SQLite databases**.

### Architecture Diagram

```mermaid
graph TD
    Client["Client / Postman / Test Tool"] -- "REST (JSON) / GraphQL" --> Gateway["API Gateway (Port 3000)"]
    
    %% Gateway Synchronous gRPC Downstream
    Gateway -- "gRPC (HTTP/2)" --> UserService["User Service (Port 50051)"]
    Gateway -- "gRPC (HTTP/2)" --> ProductService["Product Service (Port 50052)"]
    Gateway -- "gRPC (HTTP/2)" --> OrderService["Order Service (Port 50053)"]
    
    %% Inter-service synchronous dependency
    OrderService -- "Synchronous gRPC (GetProduct price)" --> ProductService
    
    %% Databases
    UserService --> UserDB[("user.db (SQLite)")]
    ProductService --> ProductDB[("product.db (SQLite)")]
    OrderService --> OrderDB[("order.db (SQLite)")]
    
    %% Event Broker Kafka
    OrderService -- "Publishes 'order-created'" --> Kafka[("Kafka Broker (Port 9092)")]
    Kafka -- "Consumes 'order-created'" --> UserService
    Kafka -- "Consumes 'order-created'" --> ProductService
    
    UserService -- "Publishes payment-completed / payment-failed" --> Kafka
    ProductService -- "Publishes inventory-reserved / inventory-failed" --> Kafka
    
    Kafka -- "Consumes outcome events" --> OrderService
    
    %% Compensation flows (Rollbacks)
    OrderService -- "Publishes compensation-refund" --> Kafka
    OrderService -- "Publishes compensation-restock" --> Kafka
    
    Kafka -- "Consumes compensation-refund" --> UserService
    Kafka -- "Consumes compensation-restock" --> ProductService
```

---

## 2. Directory Structure & File Map

The root project is structured as a monorepo using **npm workspaces**. Here is a description of what each file and folder in the application is responsible for:

```text
├── Projet_Microservices.md       # Original academic requirements and evaluation rubric.
├── README.md                     # Quickstart documentation, port summaries, and testing steps.
├── docker-compose.yml            # Orchestrates the Kafka 4.0 broker running in KRaft mode.
├── package.json                  # Root configurations, dev scripts, and workspaces definitions.
├── tsconfig.json                 # Root TypeScript compilation guidelines.
├── test-endpoints.mjs            # E-2-E integration tests (executes successful & failed Saga checkouts).
├── gateway_postman_collection.json # Exported Postman collection for REST and GraphQL endpoints.
│
├── shared/                       # Shared contracts and protocol definitions
│   └── proto/                    # Protobuf contracts defining gRPC APIs
│       ├── user.proto            # Schema for UserService (GetUser, CreateUser, UpdateUserBalance, ListUsers).
│       ├── product.proto         # Schema for ProductService (GetProduct, CreateProduct, UpdateProductStock, ListProducts).
│       └── order.proto           # Schema for OrderService (GetOrder, CreateOrder, ListOrders).
│
├── gateway/                      # API Gateway (Public Entrance)
│   ├── package.json              # Dependencies (Express, Apollo Server, gRPC, Protoloader).
│   ├── tsconfig.json             # Gateway TypeScript configurations.
│   └── src/
│       ├── index.ts              # Boots Express REST server and mounts Apollo GraphQL middleware.
│       ├── grpc-clients.ts       # Initializes and exports stubs (gRPC client instances) for microservices.
│       ├── rest/
│       │   └── index.ts          # Express Router exposing CRUD REST endpoints mapped to gRPC clients.
│       └── graphql/
│           └── index.ts          # GraphQL TypeDefs (schemas) and Resolvers mapping operations to gRPC.
│
└── services/                     # Back-end microservices folder
    ├── user.db                   # SQLite database holding User accounts.
    ├── product.db                # SQLite database holding Product inventory.
    ├── order.db                  # SQLite database holding Orders ledger.
    │
    ├── user-service/             # User Management Service
    │   ├── src/
    │   │   ├── db.ts             # SQLite operations (get user, create, update balance, list) using 'better-sqlite3'.
    │   │   ├── seed.ts           # Hard resets and seeds user database with default accounts.
    │   │   └── index.ts          # Starts gRPC server & Kafka listeners to handle billing/refunds.
    │   └── package.json
    │
    ├── product-service/          # Product Inventory Service
    │   ├── src/
    │   │   ├── db.ts             # SQLite operations (get product, create, update stock, list).
    │   │   ├── seed.ts           # Hard resets and seeds product stock database.
    │   │   └── index.ts          # Starts gRPC server & Kafka listeners to handle stock reserves/compensations.
    │   └── package.json
    │
    └── order-service/            # Order Processing Service (Saga Orchestrator)
        ├── src/
        │   ├── db.ts             # SQLite operations (get order, create, update statuses, list).
        │   ├── seed.ts           # Cleanses order log table.
        │   └── index.ts          # Starts gRPC server & manages the Saga transaction state machine.
        └── package.json
```

---

## 3. Core Technologies & Architectural Patterns

### 1. API Gateway (REST & GraphQL Proxy)
The gateway exposes a single entrypoint for external clients.
*   **REST Router**: Implemented via Express, routing URLs like `/api/users` and `/api/products` directly into synchronous gRPC requests.
*   **GraphQL Server**: Powered by Apollo Server, it mounts on `/graphql`. It allows client applications to request exact fields (e.g. only get a user's `name` and `balance` without email), reducing HTTP payload overhead. Resolvers translate these requests into async-wrapped gRPC calls.
*   **No Business Logic**: The gateway is light, stateless, and only acts as a protocol translation proxy.

### 2. gRPC (Inter-Service Synchronous Messaging)
*   Communication between the API Gateway and microservices uses gRPC (HTTP/2, binary serialization).
*   This ensures type-safety via Protobuf definitions (`.proto`) and extremely fast communication compared to traditional internal REST interfaces.
*   **Synchronous Chain**: When placing an order, the Order Service fetches the current price of the product from the Product Service synchronously over gRPC before persisting the order in its DB.

### 3. Kafka (Event Choreography & Saga Pattern)
To keep the databases decoupled and avoid distributed locking across services, the **Saga Choreography Pattern** is implemented using Kafka.
*   **Saga Orchestration & States**: The Order Service orchestrates the transactions. It creates orders with state `PENDING`.
*   **Decoupled Workflows**: User Service and Product Service listen to order events asynchronously, verify constraints (wallet funds & physical stock), commit local transactions, and report results back via Kafka.
*   **Compensation Actions**: If a transaction fails (e.g., product out of stock), Kafka triggers compensation workflows (like restocking or restoring user wallet balances) to preserve global eventual consistency.

### 4. Separate Databases (Database-per-Service)
*   **SQLite3**: Each service has its own database file (`user.db`, `product.db`, `order.db`).
*   No service can query another service's database directly. This enforces strict service boundary isolation.

---

## 4. Detailed Component & Service Analysis

### A. Shared Protobuf Contracts (`shared/proto/`)
These act as the API specifications.
*   **`user.proto`**: Exposes `GetUser`, `CreateUser`, `UpdateUserBalance`, and `ListUsers`.
*   **`product.proto`**: Exposes `GetProduct`, `CreateProduct`, `UpdateProductStock`, and `ListProducts`.
*   **`order.proto`**: Exposes `GetOrder`, `CreateOrder`, and `ListOrders`.

### B. The API Gateway (`gateway/src/`)
*   **`grpc-clients.ts`**: Imports `.proto` configurations and exposes client stubs (`userClient`, `productClient`, `orderClient`) pointing to target ports (`50051`, `50052`, `50053`).
*   **`rest/index.ts`**: Implements endpoints for CRUD operations. Converts JSON req bodies, submits them to the gRPC clients, and translates gRPC status codes (like `grpc.status.NOT_FOUND` which returns code `5`) into standard HTTP status codes (e.g., `404 Not Found`).
*   **`graphql/index.ts`**: Defines the GraphQL schema (`typeDefs`) mapping to User, Product, and Order structures, and contains `resolvers` that handle incoming GraphQL Queries and Mutations. Resolvers encapsulate gRPC callback interfaces inside native ES Promises (`new Promise((resolve, reject) => ...)`).

### C. User Service (`services/user-service/`)
*   **Database (`db.ts`)**: Operates on `user.db`. Standard methods to fetch users, insert a new record, and subtract or add balance values.
*   **Core Server (`index.ts`)**:
    *   Exposes the gRPC endpoint on port `50051`.
    *   Subscribes to Kafka topic `order-created`. When a message arrives, it verifies if the user has enough money (`user.balance >= totalPrice`). If yes, it deducts the amount from the DB and publishes `payment-completed`. Otherwise, it publishes `payment-failed`.
    *   Subscribes to Kafka topic `compensation-refund`. If an order fails down the line, it adds the deducted money back to the user's balance.

### D. Product Service (`services/product-service/`)
*   **Database (`db.ts`)**: Operates on `product.db`. Standard methods to query items, create products, and modify stock quantities.
*   **Core Server (`index.ts`)**:
    *   Exposes the gRPC endpoint on port `50052`.
    *   Subscribes to Kafka topic `order-created`. When a message arrives, it verifies if the stock satisfies the quantity (`product.stock >= quantity`). If yes, it decrements the stock in the DB and publishes `inventory-reserved`. Otherwise, it publishes `inventory-failed`.
    *   Subscribes to Kafka topic `compensation-restock`. If an order fails down the line, it increments the stock back in the DB.

### E. Order Service (`services/order-service/`)
*   **Database (`db.ts`)**: Operates on `order.db`. Manages the orders state. Every order records its overall state (`status`) as well as sub-states: `payment_status` and `inventory_status`.
*   **Core Server (`index.ts`)**:
    *   Exposes the gRPC endpoint on port `50053`.
    *   **Synchronous pricing call**: In `createOrder`, it calls the Product Service via gRPC client `productClient.getProduct` to fetch the item price. It computes the total cost, writes the order to the database with state `PENDING`, and publishes the event to `order-created`.
    *   **Saga Orchestrator Engine**: Listens to responses on `payment-completed`, `payment-failed`, `inventory-reserved`, and `inventory-failed`.

---

## 5. Saga Pattern Event Flows (Step-by-Step)

The tables below describe the exact chronological sequence of Kafka events and DB writes.

### Case 1: Successful Order Saga (Alice purchases a gaming mouse)

```mermaid
sequenceDiagram
    autonumber
    Client->>Gateway: POST /api/orders (usr_1, prd_1, qty: 2)
    Gateway->>ProductService: gRPC: GetProduct(prd_1)
    ProductService-->>Gateway: Return Price ($49.99)
    Gateway->>OrderService: gRPC: CreateOrder(usr_1, prd_1, qty: 2)
    Note over OrderService: Writes Order (ord_xyz) to DB<br/>Status: PENDING<br/>Payment: PENDING<br/>Inventory: PENDING
    OrderService-->>Gateway: Return Order Details (Status: PENDING)
    Gateway-->>Client: HTTP 201 Created
    
    %% Kafka Flow Begins
    OrderService->>Kafka: Publish event to 'order-created' (orderId: ord_xyz, totalPrice: $99.98)
    
    par Processing Payment
        Kafka->>UserService: Consume 'order-created'
        Note over UserService: Deducts $99.98 from usr_1's balance
        UserService->>Kafka: Publish event to 'payment-completed' (orderId: ord_xyz)
    and Reserving Inventory
        Kafka->>ProductService: Consume 'order-created'
        Note over ProductService: Deducts 2 units from prd_1's stock
        ProductService->>Kafka: Publish event to 'inventory-reserved' (orderId: ord_xyz)
    end
    
    %% Order Service consolidates
    Kafka->>OrderService: Consume 'payment-completed'
    Note over OrderService: Set paymentStatus = SUCCESS
    Kafka->>OrderService: Consume 'inventory-reserved'
    Note over OrderService: Set inventoryStatus = SUCCESS
    Note over OrderService: Updates Order (ord_xyz) to Status: COMPLETED
```

| Step | Component | Action | Details / Topic | State |
| :--- | :--- | :--- | :--- | :--- |
| **1** | Client | Submits checkout | Sends order request to Gateway | N/A |
| **2** | Gateway | Fetch Price | Calls `getProduct` (gRPC) to Product Service | N/A |
| **3** | Gateway | Create Order | Sends `createOrder` (gRPC) to Order Service | N/A |
| **4** | Order Service | Persist Pending | Writes order to SQLite database | Order: `PENDING`, Payment: `PENDING`, Inventory: `PENDING` |
| **5** | Order Service | Publish Trigger | Publishes payload to Kafka | Topic: `order-created` |
| **6a** | User Service | Debit balance | Deducts money (`updateBalance`) in SQLite | User balance decremented |
| **6b** | User Service | Publish Completed | Publishes payload to Kafka | Topic: `payment-completed` |
| **7a** | Product Service | Reserve stock | Decrements stock (`updateStock`) in SQLite | Product stock decremented |
| **7b** | Product Service | Publish Reserved | Publishes payload to Kafka | Topic: `inventory-reserved` |
| **8** | Order Service | Complete Order | Receives both success events. Updates Order | Order: `COMPLETED`, Payment: `SUCCESS`, Inventory: `SUCCESS` |

---

### Case 2: Insufficient Funds Failure Saga (Bob purchases monitor)

In this case, the user does not have enough balance, but the product is in stock.

```mermaid
sequenceDiagram
    autonumber
    Client->>Gateway: POST /api/orders (usr_2, prd_3, qty: 1)
    Gateway->>ProductService: gRPC: GetProduct(prd_3)
    ProductService-->>Gateway: Return Price ($349.99)
    Gateway->>OrderService: gRPC: CreateOrder(usr_2, prd_3, qty: 1)
    Note over OrderService: Writes Order (ord_fail) to DB<br/>Status: PENDING
    OrderService-->>Gateway: Return Order Details (Status: PENDING)
    Gateway-->>Client: HTTP 201 Created
    
    %% Kafka Flow Begins
    OrderService->>Kafka: Publish event to 'order-created' (orderId: ord_fail)
    
    par Processing Payment
        Kafka->>UserService: Consume 'order-created'
        Note over UserService: Bob's balance ($50.00) < Price ($349.99)<br/>Payment Rejected!
        UserService->>Kafka: Publish event to 'payment-failed' (orderId: ord_fail)
    and Reserving Inventory
        Kafka->>ProductService: Consume 'order-created'
        Note over ProductService: Deducts 1 unit from prd_3's stock
        ProductService->>Kafka: Publish event to 'inventory-reserved' (orderId: ord_fail)
    end
    
    %% Consolidated responses
    Kafka->>OrderService: Consume 'payment-failed'
    Note over OrderService: Set status = FAILED<br/>paymentStatus = FAILED
    
    %% Rollback triggers because inventory-reserved is now success but payment is failed
    Kafka->>OrderService: Consume 'inventory-reserved'
    Note over OrderService: Detects Order is already FAILED!<br/>Triggers compensation
    OrderService->>Kafka: Publish event to 'compensation-restock' (productId: prd_3, quantity: 1)
    
    %% Product Service undoes its reserve
    Kafka->>ProductService: Consume 'compensation-restock'
    Note over ProductService: Adds 1 unit back to prd_3's stock
```

| Step | Component | Action | Details / Topic | State |
| :--- | :--- | :--- | :--- | :--- |
| **1** | Client | Submits checkout | Sends order request to Gateway | N/A |
| **2** | Order Service | Persist Pending | Writes order to SQLite database | Order: `PENDING` |
| **3** | Order Service | Publish Trigger | Publishes payload to Kafka | Topic: `order-created` |
| **4a** | User Service | Check Balance | Detects insufficient balance. Rejects transaction. | User balance unchanged |
| **4b** | User Service | Publish Failure | Publishes payload to Kafka | Topic: `payment-failed` |
| **5a** | Product Service | Reserve stock | Decrements stock (`updateStock`) in SQLite | Product stock decremented |
| **5b** | Product Service | Publish Reserved | Publishes payload to Kafka | Topic: `inventory-reserved` |
| **6** | Order Service | Process Failure | Receives `payment-failed`. Marks order as failed. | Order: `FAILED`, Payment: `FAILED` |
| **7** | Order Service | Process Success | Receives `inventory-reserved` on already failed Order. | Triggers Rollback |
| **8** | Order Service | Trigger Compensation | Publishes rollback details to Kafka | Topic: `compensation-restock` |
| **9** | Product Service | Restock Stock | Adds the reserved quantity back to SQLite | Product stock restored |

> [!NOTE]
> The same workflow works in reverse: if the user payment succeeds but product stock is insufficient, the Order Service marks the order as `FAILED`, detects that payment succeeded, publishes a `compensation-refund` event, and the User Service returns the money to the user's wallet.

---

## 6. Kafka Topic Registry & Schema Payloads

The system relies on JSON payloads over Kafka. Below is a dictionary of topics and their message fields:

### 1. `order-created`
Published by **Order Service**. Informing services that checkout has started.
```json
{
  "orderId": "ord_1234abc",
  "userId": "usr_1",
  "productId": "prd_1",
  "quantity": 2,
  "totalPrice": 99.98
}
```

### 2. `payment-completed`
Published by **User Service**. Confirms wallet funds have been successfully debited.
```json
{
  "orderId": "ord_1234abc"
}
```

### 3. `payment-failed`
Published by **User Service**. Explains payment rejection.
```json
{
  "orderId": "ord_1234abc",
  "reason": "Insufficient wallet balance"
}
```

### 4. `inventory-reserved`
Published by **Product Service**. Confirms warehouse stock has been successfully reserved.
```json
{
  "orderId": "ord_1234abc"
}
```

### 5. `inventory-failed`
Published by **Product Service**. Explains warehouse rejection.
```json
{
  "orderId": "ord_1234abc",
  "reason": "Insufficient stock quantity"
}
```

### 6. `compensation-refund`
Published by **Order Service** (Saga Rollback). Instructs User Service to refund the customer.
```json
{
  "orderId": "ord_1234abc",
  "userId": "usr_1",
  "amount": 99.98
}
```

### 7. `compensation-restock`
Published by **Order Service** (Saga Rollback). Instructs Product Service to return items to inventory.
```json
{
  "orderId": "ord_1234abc",
  "productId": "prd_1",
  "quantity": 2
}
```

---

## 7. How to run and verify the system

1.  **Launch Infrastructure**: Ensure Docker is running, then run `docker compose up -d` in the root workspace to launch the KRaft Kafka container.
2.  **Install dependencies**: Run `npm install` at the root workspace (npm will automatically install dependencies in all workspace services).
3.  **Boot Dev Servers**: Run `npm run dev` to start all four services concurrently.
4.  **Execute Integration Tests**: Run `node test-endpoints.mjs` in a separate terminal. It asserts correct database mutations and Saga flow sequences.

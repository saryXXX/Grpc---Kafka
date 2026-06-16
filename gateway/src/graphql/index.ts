/**
 * ============================================================================
 * GRAPHQL SCHEMA & RESOLVERS
 * ============================================================================
 * 
 * DESIGN RATIONALE:
 * - GraphQL offers client-driven querying, allowing frontends to specify the exact
 *   fields they need (preventing over-fetching) and aggregate multiple entity fetches
 *   (Users, Products, Orders) into a single HTTP POST request to `/graphql`.
 * - Unlike REST, which is route-and-verb centric, GraphQL exposes a single endpoint
 *   and categorizes requests into:
 *     - Queries: Read-only operations (corresponds to GET).
 *     - Mutations: Side-effect operations that write/modify data (corresponds to POST/PUT).
 * 
 * PROXY & PROMISE WRAPPING:
 * - Node.js gRPC client stubs are natively callback-based.
 * - To integrate cleanly with Apollo Server's asynchronous resolver execution model,
 *   resolvers wrap gRPC callback invocations inside Promises, resolving on success
 *   and rejecting on gRPC service errors.
 * ============================================================================
 */

import { userClient, productClient, orderClient } from '../grpc-clients.js';

export const typeDefs = `#graphql
  type User {
    id: ID!
    name: String!
    email: String!
    balance: Float!
  }

  type Product {
    id: ID!
    name: String!
    price: Float!
    stock: Int!
  }

  type Order {
    id: ID!
    userId: String!
    productId: String!
    quantity: Int!
    totalPrice: Float!
    status: String!
    paymentStatus: String!
    inventoryStatus: String!
    createdAt: String!
  }

  type Query {
    users: [User!]!
    user(id: ID!): User
    products: [Product!]!
    product(id: ID!): Product
    orders: [Order!]!
    order(id: ID!): Order
  }

  type Mutation {
    createUser(name: String!, email: String!, balance: Float!): User!
    createProduct(name: String!, price: Float!, stock: Int!): Product!
    createOrder(userId: String!, productId: String!, quantity: Int!): Order!
  }
`;

export const resolvers = {
  Query: {
    users: async () => {
      return new Promise<any[]>((resolve, reject) => {
        userClient.listUsers({}, (err: any, data: any) => {
          if (err) return reject(new Error(err.details || err.message));
          resolve(data.users || []);
        });
      });
    },
    user: async (_: any, { id }: { id: string }) => {
      return new Promise<any>((resolve, reject) => {
        userClient.getUser({ id }, (err: any, data: any) => {
          if (err) {
            if (err.code === 5) return resolve(null); // NOT_FOUND
            return reject(new Error(err.details || err.message));
          }
          resolve(data);
        });
      });
    },
    products: async () => {
      return new Promise<any[]>((resolve, reject) => {
        productClient.listProducts({}, (err: any, data: any) => {
          if (err) return reject(new Error(err.details || err.message));
          resolve(data.products || []);
        });
      });
    },
    product: async (_: any, { id }: { id: string }) => {
      return new Promise<any>((resolve, reject) => {
        productClient.getProduct({ id }, (err: any, data: any) => {
          if (err) {
            if (err.code === 5) return resolve(null); // NOT_FOUND
            return reject(new Error(err.details || err.message));
          }
          resolve(data);
        });
      });
    },
    orders: async () => {
      return new Promise<any[]>((resolve, reject) => {
        orderClient.listOrders({}, (err: any, data: any) => {
          if (err) return reject(new Error(err.details || err.message));
          resolve(data.orders || []);
        });
      });
    },
    order: async (_: any, { id }: { id: string }) => {
      return new Promise<any>((resolve, reject) => {
        orderClient.getOrder({ id }, (err: any, data: any) => {
          if (err) {
            if (err.code === 5) return resolve(null); // NOT_FOUND
            return reject(new Error(err.details || err.message));
          }
          resolve(data);
        });
      });
    },
  },
  Mutation: {
    createUser: async (_: any, { name, email, balance }: { name: string; email: string; balance: number }) => {
      return new Promise<any>((resolve, reject) => {
        userClient.createUser({ name, email, balance }, (err: any, data: any) => {
          if (err) return reject(new Error(err.details || err.message));
          resolve(data);
        });
      });
    },
    createProduct: async (_: any, { name, price, stock }: { name: string; price: number; stock: number }) => {
      return new Promise<any>((resolve, reject) => {
        productClient.createProduct({ name, price, stock }, (err: any, data: any) => {
          if (err) return reject(new Error(err.details || err.message));
          resolve(data);
        });
      });
    },
    createOrder: async (_: any, { userId, productId, quantity }: { userId: string; productId: string; quantity: number }) => {
      return new Promise<any>((resolve, reject) => {
        orderClient.createOrder({ userId, productId, quantity }, (err: any, data: any) => {
          if (err) return reject(new Error(err.details || err.message));
          resolve(data);
        });
      });
    },
  },
};

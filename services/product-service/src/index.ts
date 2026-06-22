import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import { Kafka } from 'kafkajs';
import { dbOperations, seedProducts } from './db.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const PROTO_PATH = join(__dirname, '../../../shared/proto/product.proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const productProto: any = grpc.loadPackageDefinition(packageDefinition).product;

// --- gRPC Implementations ---
function getProduct(call: any, callback: any) {
  try {
    const product = dbOperations.getProduct(call.request.id);
    if (!product) {
      return callback({
        code: grpc.status.NOT_FOUND,
        details: 'Product not found',
      });
    }
    callback(null, product);
  } catch (error: any) {
    callback({
      code: grpc.status.INTERNAL,
      details: error.message,
    });
  }
}

function createProduct(call: any, callback: any) {
  try {
    const { name, price, stock } = call.request;
    const id = 'prd_' + Math.random().toString(36).substring(2, 9);
    const newProduct = dbOperations.createProduct(id, name, price, stock);
    callback(null, newProduct);
  } catch (error: any) {
    callback({
      code: grpc.status.INTERNAL,
      details: error.message,
    });
  }
}

function updateProductStock(call: any, callback: any) {
  try {
    const { id, quantity } = call.request;
    const updatedProduct = dbOperations.updateStock(id, quantity);
    if (!updatedProduct) {
      return callback({
        code: grpc.status.NOT_FOUND,
        details: 'Product not found',
      });
    }
    callback(null, updatedProduct);
  } catch (error: any) {
    callback({
      code: grpc.status.INTERNAL,
      details: error.message,
    });
  }
}

function listProducts(call: any, callback: any) {
  try {
    const products = dbOperations.listProducts();
    callback(null, { products });
  } catch (error: any) {
    callback({
      code: grpc.status.INTERNAL,
      details: error.message,
    });
  }
}

// --- Kafka Event Handler ---
async function initKafka() {
  const kafka = new Kafka({
    clientId: 'product-service',
    brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
  });

  let initialized = false;
  while (!initialized) {
    const producer = kafka.producer();
    const consumer = kafka.consumer({ groupId: 'product-service-group' });
    const admin = kafka.admin();

    try {
      await admin.connect();
      await producer.connect();
      await consumer.connect();
      console.log('Product Service: Connected to Kafka.');

      // Pre-create topics to prevent partition errors
      try {
        await admin.createTopics({
          topics: [
            { topic: 'order-created' },
            { topic: 'compensation-restock' },
            { topic: 'inventory-reserved' },
            { topic: 'inventory-failed' }
          ]
        });
        console.log('Product Service: Topics verified/created.');
      } catch (err: any) {
        console.warn('Product Service: Topic creation warning:', err.message);
      } finally {
        await admin.disconnect();
      }

      // Subscribe to topics
      await consumer.subscribe({ topic: 'order-created', fromBeginning: true });
      await consumer.subscribe({ topic: 'compensation-restock', fromBeginning: true });

      await consumer.run({
        eachMessage: async ({ topic, message }) => {
          if (!message.value) return;
          const payloadString = message.value.toString();
          const payload = JSON.parse(payloadString);

          console.log(`Product Service: Received Kafka message on [${topic}]:`, payload);

          if (topic === 'order-created') {
            const { orderId, productId, quantity } = payload;
            
            try {
              const product = dbOperations.getProduct(productId);
              if (!product) {
                console.log(`Product Service: Product ${productId} not found for Order ${orderId}.`);
                await producer.send({
                  topic: 'inventory-failed',
                  messages: [{ value: JSON.stringify({ orderId, reason: 'Product not found' }) }],
                });
                return;
              }

              if (product.stock < quantity) {
                console.log(`Product Service: Insufficient stock for Product ${productId}. Stock: ${product.stock}, Requested: ${quantity}`);
                await producer.send({
                  topic: 'inventory-failed',
                  messages: [{ value: JSON.stringify({ orderId, reason: 'Insufficient stock quantity' }) }],
                });
                return;
              }

              // Decrement stock
              dbOperations.updateStock(productId, -quantity);
              console.log(`Product Service: Stock reserved. Decremented ${quantity} items for Product ${productId}.`);
              
              await producer.send({
                topic: 'inventory-reserved',
                messages: [{ value: JSON.stringify({ orderId }) }],
              });
            } catch (err: any) {
              console.error(`Product Service: Error reserving stock for Order ${orderId}:`, err);
              await producer.send({
                topic: 'inventory-failed',
                messages: [{ value: JSON.stringify({ orderId, reason: err.message }) }],
              });
            }
          } 
          
          else if (topic === 'compensation-restock') {
            const { productId, quantity, orderId } = payload;
            try {
              dbOperations.updateStock(productId, quantity);
              console.log(`Product Service: Compensated/Restocked ${quantity} items of Product ${productId} for Order ${orderId}.`);
            } catch (err: any) {
              console.error(`Product Service: Failed to process restock compensation for Product ${productId}:`, err);
            }
          }
        },
      });

      initialized = true;
      console.log('Product Service: Kafka initialization completed.');
    } catch (e: any) {
      console.warn(`Product Service: Kafka initialization failed (${e.message}), retrying in 3s...`);
      try {
        await consumer.disconnect();
      } catch (err) {}
      try {
        await producer.disconnect();
      } catch (err) {}
      try {
        await admin.disconnect();
      } catch (err) {}
      await new Promise((resolve) => setTimeout(resolve, 3000));
    }
  }
}

function main() {
  seedProducts();

  // Initialize Kafka in background
  initKafka().catch((err) => {
    console.error('Product Service: Kafka initialization failed:', err);
  });

  const server = new grpc.Server();
  server.addService(productProto.ProductService.service, {
    getProduct,
    createProduct,
    updateProductStock,
    listProducts,
  });

  const PORT = process.env.PORT || '50052';
  server.bindAsync(`0.0.0.0:${PORT}`, grpc.ServerCredentials.createInsecure(), (err, port) => {
    if (err) {
      console.error(`Product Service: Failed to bind server: ${err.message}`);
      return;
    }
    console.log(`Product Service: Server running at http://0.0.0.0:${port}`);
  });
}

main();

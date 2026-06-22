import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import { Kafka, Producer } from 'kafkajs';
import { dbOperations } from './db.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const ORDER_PROTO_PATH = join(__dirname, '../../../shared/proto/order.proto');
const PRODUCT_PROTO_PATH = join(__dirname, '../../../shared/proto/product.proto');

// Load Order proto for the server
const orderPackageDefinition = protoLoader.loadSync(ORDER_PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});
const orderProto: any = grpc.loadPackageDefinition(orderPackageDefinition).order;

// Load Product proto for the client
const productPackageDefinition = protoLoader.loadSync(PRODUCT_PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});
const productProto: any = grpc.loadPackageDefinition(productPackageDefinition).product;

// Product gRPC Client
const productClient = new productProto.ProductService(
  process.env.PRODUCT_SERVICE_URL || 'localhost:50052',
  grpc.credentials.createInsecure()
);

// Global Kafka Producer reference
let kafkaProducer: Producer | null = null;

function getOrder(call: any, callback: any) {
  try {
    const order = dbOperations.getOrder(call.request.id);
    if (!order) {
      return callback({
        code: grpc.status.NOT_FOUND,
        details: 'Order not found',
      });
    }
    callback(null, {
      id: order.id,
      userId: order.user_id,
      productId: order.product_id,
      quantity: order.quantity,
      totalPrice: order.total_price,
      status: order.status,
      paymentStatus: order.payment_status,
      inventoryStatus: order.inventory_status,
      createdAt: order.created_at
    });
  } catch (error: any) {
    callback({
      code: grpc.status.INTERNAL,
      details: error.message,
    });
  }
}

function createOrder(call: any, callback: any) {
  try {
    const { userId, productId, quantity } = call.request;

    // Contact Product Service synchronously via gRPC to fetch current product price
    productClient.getProduct({ id: productId }, (err: any, product: any) => {
      if (err) {
        return callback({
          code: grpc.status.NOT_FOUND,
          details: `Failed to fetch product details: ${err.details || err.message}`,
        });
      }

      if (!product) {
        return callback({
          code: grpc.status.NOT_FOUND,
          details: 'Product not found',
        });
      }

      const totalPrice = product.price * quantity;
      const id = 'ord_' + Math.random().toString(36).substring(2, 9);
      
      const newOrder = dbOperations.createOrder(id, userId, productId, quantity, totalPrice);
      
      // Publish order-created event to Kafka asynchronously
      if (kafkaProducer) {
        kafkaProducer.send({
          topic: 'order-created',
          messages: [{
            value: JSON.stringify({
              orderId: newOrder.id,
              userId: newOrder.user_id,
              productId: newOrder.product_id,
              quantity: newOrder.quantity,
              totalPrice: newOrder.total_price
            })
          }]
        }).then(() => {
          console.log(`Order Service: Published order-created event for Order ${newOrder.id}`);
        }).catch((kafkaErr) => {
          console.error(`Order Service: Failed to publish order-created event to Kafka:`, kafkaErr);
        });
      } else {
        console.warn('Order Service: Kafka producer is not connected. Event not sent.');
      }

      callback(null, {
        id: newOrder.id,
        userId: newOrder.user_id,
        productId: newOrder.product_id,
        quantity: newOrder.quantity,
        totalPrice: newOrder.total_price,
        status: newOrder.status,
        paymentStatus: newOrder.payment_status,
        inventoryStatus: newOrder.inventory_status,
        createdAt: newOrder.created_at
      });
    });
  } catch (error: any) {
    callback({
      code: grpc.status.INTERNAL,
      details: error.message,
    });
  }
}

function listOrders(call: any, callback: any) {
  try {
    const orders = dbOperations.listOrders().map(order => ({
      id: order.id,
      userId: order.user_id,
      productId: order.product_id,
      quantity: order.quantity,
      totalPrice: order.total_price,
      status: order.status,
      paymentStatus: order.payment_status,
      inventoryStatus: order.inventory_status,
      createdAt: order.created_at
    }));
    callback(null, { orders });
  } catch (error: any) {
    callback({
      code: grpc.status.INTERNAL,
      details: error.message,
    });
  }
}

// --- Kafka Saga Orchestrator ---
async function initKafka() {
  const kafka = new Kafka({
    clientId: 'order-service',
    brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
  });

  let initialized = false;
  while (!initialized) {
    kafkaProducer = kafka.producer();
    const consumer = kafka.consumer({ groupId: 'order-service-group' });
    const admin = kafka.admin();

    try {
      await admin.connect();
      await kafkaProducer.connect();
      await consumer.connect();
      console.log('Order Service: Connected to Kafka.');

      // Pre-create topics to prevent partition errors
      try {
        await admin.createTopics({
          topics: [
            { topic: 'order-created' },
            { topic: 'compensation-refund' },
            { topic: 'compensation-restock' },
            { topic: 'payment-completed' },
            { topic: 'payment-failed' },
            { topic: 'inventory-reserved' },
            { topic: 'inventory-failed' }
          ]
        });
        console.log('Order Service: Topics verified/created.');
      } catch (err: any) {
        console.warn('Order Service: Topic creation warning:', err.message);
      } finally {
        await admin.disconnect();
      }

      // Subscribe to all Saga outcome topics
      await consumer.subscribe({ topic: 'payment-completed', fromBeginning: true });
      await consumer.subscribe({ topic: 'payment-failed', fromBeginning: true });
      await consumer.subscribe({ topic: 'inventory-reserved', fromBeginning: true });
      await consumer.subscribe({ topic: 'inventory-failed', fromBeginning: true });

      await consumer.run({
        eachMessage: async ({ topic, message }) => {
          if (!message.value) return;
          const payloadString = message.value.toString();
          const payload = JSON.parse(payloadString);

          console.log(`Order Service: Received Saga response on [${topic}]:`, payload);

          const { orderId } = payload;
          const order = dbOperations.getOrder(orderId);
          if (!order) {
            console.warn(`Order Service: Order ${orderId} not found in database.`);
            return;
          }

          if (topic === 'payment-completed') {
            if (order.status === 'FAILED') {
              // Rollback: payment arrived late, but order already failed due to inventory. Refund immediately.
              console.log(`Order Service: Order ${orderId} already FAILED. Triggering payment refund.`);
              await kafkaProducer!.send({
                topic: 'compensation-refund',
                messages: [{ value: JSON.stringify({ userId: order.user_id, amount: order.total_price, orderId }) }]
              });
              dbOperations.updateStatuses(orderId, { paymentStatus: 'SUCCESS' });
            } else {
              const updated = dbOperations.updateStatuses(orderId, { paymentStatus: 'SUCCESS' });
              if (updated && updated.inventory_status === 'SUCCESS') {
                dbOperations.updateStatuses(orderId, { status: 'COMPLETED' });
                console.log(`Order Service: Saga complete. Order ${orderId} is now COMPLETED.`);
              }
            }
          }

          else if (topic === 'inventory-reserved') {
            if (order.status === 'FAILED') {
              // Rollback: inventory arrived late, but order already failed due to payment. Restock immediately.
              console.log(`Order Service: Order ${orderId} already FAILED. Triggering stock restock.`);
              await kafkaProducer!.send({
                topic: 'compensation-restock',
                messages: [{ value: JSON.stringify({ productId: order.product_id, quantity: order.quantity, orderId }) }]
              });
              dbOperations.updateStatuses(orderId, { inventoryStatus: 'SUCCESS' });
            } else {
              const updated = dbOperations.updateStatuses(orderId, { inventoryStatus: 'SUCCESS' });
              if (updated && updated.payment_status === 'SUCCESS') {
                dbOperations.updateStatuses(orderId, { status: 'COMPLETED' });
                console.log(`Order Service: Saga complete. Order ${orderId} is now COMPLETED.`);
              }
            }
          }

          else if (topic === 'payment-failed') {
            const { reason } = payload;
            console.log(`Order Service: Payment failed for Order ${orderId} because: ${reason}`);
            
            dbOperations.updateStatuses(orderId, { status: 'FAILED', paymentStatus: 'FAILED' });

            // If inventory was already reserved, trigger compensation
            if (order.inventory_status === 'SUCCESS') {
              console.log(`Order Service: Triggering restock compensation for Product ${order.product_id}.`);
              await kafkaProducer!.send({
                topic: 'compensation-restock',
                messages: [{ value: JSON.stringify({ productId: order.product_id, quantity: order.quantity, orderId }) }]
              });
            }
          }

          else if (topic === 'inventory-failed') {
            const { reason } = payload;
            console.log(`Order Service: Inventory reservation failed for Order ${orderId} because: ${reason}`);

            dbOperations.updateStatuses(orderId, { status: 'FAILED', inventoryStatus: 'FAILED' });

            // If payment was already processed, trigger compensation
            if (order.payment_status === 'SUCCESS') {
              console.log(`Order Service: Triggering refund compensation for User ${order.user_id}.`);
              await kafkaProducer!.send({
                topic: 'compensation-refund',
                messages: [{ value: JSON.stringify({ userId: order.user_id, amount: order.total_price, orderId }) }]
              });
            }
          }
        },
      });

      initialized = true;
      console.log('Order Service: Kafka initialization completed.');
    } catch (e: any) {
      console.warn(`Order Service: Kafka initialization failed (${e.message}), retrying in 3s...`);
      try {
        await consumer.disconnect();
      } catch (err) {}
      try {
        await kafkaProducer.disconnect();
      } catch (err) {}
      try {
        await admin.disconnect();
      } catch (err) {}
      await new Promise((resolve) => setTimeout(resolve, 3000));
    }
  }
}

function main() {
  // Initialize Kafka in background
  initKafka().catch((err) => {
    console.error('Order Service: Kafka initialization failed:', err);
  });

  const server = new grpc.Server();
  server.addService(orderProto.OrderService.service, {
    getOrder,
    createOrder,
    listOrders,
  });

  const PORT = process.env.PORT || '50053';
  server.bindAsync(`0.0.0.0:${PORT}`, grpc.ServerCredentials.createInsecure(), (err, port) => {
    if (err) {
      console.error(`Order Service: Failed to bind server: ${err.message}`);
      return;
    }
    console.log(`Order Service: Server running at http://0.0.0.0:${port}`);
  });
}

main();

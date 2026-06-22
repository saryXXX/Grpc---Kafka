import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import { Kafka } from 'kafkajs';
import { dbOperations, seedUsers } from './db.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const PROTO_PATH = join(__dirname, '../../../shared/proto/user.proto');

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const userProto: any = grpc.loadPackageDefinition(packageDefinition).user;

// --- gRPC Implementations ---
function getUser(call: any, callback: any) {
  try {
    const user = dbOperations.getUser(call.request.id);
    if (!user) {
      return callback({
        code: grpc.status.NOT_FOUND,
        details: 'User not found',
      });
    }
    callback(null, user);
  } catch (error: any) {
    callback({
      code: grpc.status.INTERNAL,
      details: error.message,
    });
  }
}

function createUser(call: any, callback: any) {
  try {
    const { name, email, balance } = call.request;
    const id = 'usr_' + Math.random().toString(36).substring(2, 9);
    const newUser = dbOperations.createUser(id, name, email, balance);
    callback(null, newUser);
  } catch (error: any) {
    callback({
      code: grpc.status.INTERNAL,
      details: error.message,
    });
  }
}

function updateUserBalance(call: any, callback: any) {
  try {
    const { id, amount } = call.request;
    const updatedUser = dbOperations.updateBalance(id, amount);
    if (!updatedUser) {
      return callback({
        code: grpc.status.NOT_FOUND,
        details: 'User not found',
      });
    }
    callback(null, updatedUser);
  } catch (error: any) {
    callback({
      code: grpc.status.INTERNAL,
      details: error.message,
    });
  }
}

function listUsers(call: any, callback: any) {
  try {
    const users = dbOperations.listUsers();
    callback(null, { users });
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
    clientId: 'user-service',
    brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
  });

  let initialized = false;
  while (!initialized) {
    const producer = kafka.producer();
    const consumer = kafka.consumer({ groupId: 'user-service-group' });
    const admin = kafka.admin();

    try {
      await admin.connect();
      await producer.connect();
      await consumer.connect();
      console.log('User Service: Connected to Kafka.');

      // Pre-create topics to prevent partition errors
      try {
        await admin.createTopics({
          topics: [
            { topic: 'order-created' },
            { topic: 'compensation-refund' },
            { topic: 'payment-completed' },
            { topic: 'payment-failed' }
          ]
        });
        console.log('User Service: Topics verified/created.');
      } catch (err: any) {
        console.warn('User Service: Topic creation warning:', err.message);
      } finally {
        await admin.disconnect();
      }

      // Subscribe to topics
      await consumer.subscribe({ topic: 'order-created', fromBeginning: true });
      await consumer.subscribe({ topic: 'compensation-refund', fromBeginning: true });

      await consumer.run({
        eachMessage: async ({ topic, message }) => {
          if (!message.value) return;
          const payloadString = message.value.toString();
          const payload = JSON.parse(payloadString);

          console.log(`User Service: Received Kafka message on [${topic}]:`, payload);

          if (topic === 'order-created') {
            const { orderId, userId, totalPrice } = payload;
            
            try {
              const user = dbOperations.getUser(userId);
              if (!user) {
                console.log(`User Service: User ${userId} not found for Order ${orderId}.`);
                await producer.send({
                  topic: 'payment-failed',
                  messages: [{ value: JSON.stringify({ orderId, reason: 'User not found' }) }],
                });
                return;
              }

              if (user.balance < totalPrice) {
                console.log(`User Service: Insufficient balance for User ${userId}. Current: ${user.balance}, Required: ${totalPrice}`);
                await producer.send({
                  topic: 'payment-failed',
                  messages: [{ value: JSON.stringify({ orderId, reason: 'Insufficient wallet balance' }) }],
                });
                return;
              }

              // Deduct balance
              dbOperations.updateBalance(userId, -totalPrice);
              console.log(`User Service: Payment processed. Deducted ${totalPrice} from User ${userId}.`);
              
              await producer.send({
                topic: 'payment-completed',
                messages: [{ value: JSON.stringify({ orderId }) }],
              });
            } catch (err: any) {
              console.error(`User Service: Error processing payment for Order ${orderId}:`, err);
              await producer.send({
                topic: 'payment-failed',
                messages: [{ value: JSON.stringify({ orderId, reason: err.message }) }],
              });
            }
          } 
          
          else if (topic === 'compensation-refund') {
            const { userId, amount, orderId } = payload;
            try {
              dbOperations.updateBalance(userId, amount);
              console.log(`User Service: Compensated/Refunded User ${userId} with ${amount} for Order ${orderId}.`);
            } catch (err: any) {
              console.error(`User Service: Failed to process refund compensation for User ${userId}:`, err);
            }
          }
        },
      });

      initialized = true;
      console.log('User Service: Kafka initialization completed.');
    } catch (e: any) {
      console.warn(`User Service: Kafka initialization failed (${e.message}), retrying in 3s...`);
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
  seedUsers();

  // Initialize Kafka in background
  initKafka().catch((err) => {
    console.error('User Service: Kafka initialization failed:', err);
  });

  const server = new grpc.Server();
  server.addService(userProto.UserService.service, {
    getUser,
    createUser,
    updateUserBalance,
    listUsers,
  });

  const PORT = process.env.PORT || '50051';
  server.bindAsync(`0.0.0.0:${PORT}`, grpc.ServerCredentials.createInsecure(), (err, port) => {
    if (err) {
      console.error(`User Service: Failed to bind server: ${err.message}`);
      return;
    }
    console.log(`User Service: Server running at http://0.0.0.0:${port}`);
  });
}

main();

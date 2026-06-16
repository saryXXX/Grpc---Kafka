import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const USER_PROTO = join(__dirname, '../../shared/proto/user.proto');
const PRODUCT_PROTO = join(__dirname, '../../shared/proto/product.proto');
const ORDER_PROTO = join(__dirname, '../../shared/proto/order.proto');

const userDef = protoLoader.loadSync(USER_PROTO, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});
const productDef = protoLoader.loadSync(PRODUCT_PROTO, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});
const orderDef = protoLoader.loadSync(ORDER_PROTO, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const userProto: any = grpc.loadPackageDefinition(userDef).user;
const productProto: any = grpc.loadPackageDefinition(productDef).product;
const orderProto: any = grpc.loadPackageDefinition(orderDef).order;

export const userClient = new userProto.UserService(
  process.env.USER_SERVICE_URL || 'localhost:50051',
  grpc.credentials.createInsecure()
);

export const productClient = new productProto.ProductService(
  process.env.PRODUCT_SERVICE_URL || 'localhost:50052',
  grpc.credentials.createInsecure()
);

export const orderClient = new orderProto.OrderService(
  process.env.ORDER_SERVICE_URL || 'localhost:50053',
  grpc.credentials.createInsecure()
);

import Database from 'better-sqlite3';
import { join } from 'path';
import { fileURLToPath } from 'url';
import { dirname } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const dbPath = join(__dirname, '../../order.db');
const db = new Database(dbPath);

// Create table if not exists
db.exec(`
  CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    total_price REAL NOT NULL,
    status TEXT NOT NULL,
    payment_status TEXT NOT NULL,
    inventory_status TEXT NOT NULL,
    created_at TEXT NOT NULL
  )
`);

export interface Order {
  id: string;
  user_id: string;
  product_id: string;
  quantity: number;
  total_price: number;
  status: string;
  payment_status: string;
  inventory_status: string;
  created_at: string;
}

export const dbOperations = {
  getOrder(id: string): Order | undefined {
    return db.prepare('SELECT * FROM orders WHERE id = ?').get(id) as Order | undefined;
  },

  createOrder(
    id: string,
    userId: string,
    productId: string,
    quantity: number,
    totalPrice: number
  ): Order {
    const createdAt = new Date().toISOString();
    db.prepare(`
      INSERT INTO orders (id, user_id, product_id, quantity, total_price, status, payment_status, inventory_status, created_at)
      VALUES (?, ?, ?, ?, ?, 'PENDING', 'PENDING', 'PENDING', ?)
    `).run(id, userId, productId, quantity, totalPrice, createdAt);

    return {
      id,
      user_id: userId,
      product_id: productId,
      quantity,
      total_price: totalPrice,
      status: 'PENDING',
      payment_status: 'PENDING',
      inventory_status: 'PENDING',
      created_at: createdAt
    };
  },

  updateStatuses(
    id: string,
    updates: { status?: string; paymentStatus?: string; inventoryStatus?: string }
  ): Order | undefined {
    const order = this.getOrder(id);
    if (!order) return undefined;

    const newStatus = updates.status ?? order.status;
    const newPaymentStatus = updates.paymentStatus ?? order.payment_status;
    const newInventoryStatus = updates.inventoryStatus ?? order.inventory_status;

    db.prepare(`
      UPDATE orders
      SET status = ?, payment_status = ?, inventory_status = ?
      WHERE id = ?
    `).run(newStatus, newPaymentStatus, newInventoryStatus, id);

    return {
      ...order,
      status: newStatus,
      payment_status: newPaymentStatus,
      inventory_status: newInventoryStatus
    };
  },

  listOrders(): Order[] {
    return db.prepare('SELECT * FROM orders ORDER BY created_at DESC').all() as Order[];
  }
};

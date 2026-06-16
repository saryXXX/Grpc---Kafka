import Database from 'better-sqlite3';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const dbPath = join(__dirname, '../../order.db');
const db = new Database(dbPath);

console.log('Order Service: Resetting/Seeding database...');

// Drop and recreate table to force a clean slate
db.exec(`
  DROP TABLE IF EXISTS orders;
  CREATE TABLE orders (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    total_price REAL NOT NULL,
    status TEXT NOT NULL,
    payment_status TEXT NOT NULL,
    inventory_status TEXT NOT NULL,
    created_at TEXT NOT NULL
  );
`);

console.log('Order Service: Database table orders initialized/cleared.');
db.close();

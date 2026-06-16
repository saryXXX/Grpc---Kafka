import Database from 'better-sqlite3';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const dbPath = join(__dirname, '../../product.db');
const db = new Database(dbPath);

console.log('Product Service: Seeding database...');

// Drop and recreate table to force a clean slate
db.exec(`
  DROP TABLE IF EXISTS products;
  CREATE TABLE products (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    price REAL NOT NULL,
    stock INTEGER NOT NULL
  );
`);

const insert = db.prepare('INSERT INTO products (id, name, price, stock) VALUES (?, ?, ?, ?)');
insert.run('prd_1', 'Wireless Gaming Mouse', 49.99, 100);
insert.run('prd_2', 'Mechanical Keyboard', 89.99, 5);
insert.run('prd_3', 'UltraWide Monitor 34"', 349.99, 10);

console.log('Product Service: Database seeded successfully with 3 products.');
db.close();

import Database from 'better-sqlite3';
import { join } from 'path';
import { fileURLToPath } from 'url';
import { dirname } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const dbPath = join(__dirname, '../../product.db');
const db = new Database(dbPath);

// Create table if not exists
db.exec(`
  CREATE TABLE IF NOT EXISTS products (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    price REAL NOT NULL,
    stock INTEGER NOT NULL
  )
`);

// Seed function
export function seedProducts() {
  const count = db.prepare('SELECT COUNT(*) as count FROM products').get() as { count: number };
  if (count.count === 0) {
    const insert = db.prepare('INSERT INTO products (id, name, price, stock) VALUES (?, ?, ?, ?)');
    insert.run('prd_1', 'Wireless Gaming Mouse', 49.99, 100);
    insert.run('prd_2', 'Mechanical Keyboard', 89.99, 5);
    insert.run('prd_3', 'UltraWide Monitor 34"', 349.99, 10);
    console.log('Product Service: Seeded mock products.');
  }
}

export interface Product {
  id: string;
  name: string;
  price: number;
  stock: number;
}

export const dbOperations = {
  getProduct(id: string): Product | undefined {
    return db.prepare('SELECT * FROM products WHERE id = ?').get(id) as Product | undefined;
  },

  createProduct(id: string, name: string, price: number, stock: number): Product {
    db.prepare('INSERT INTO products (id, name, price, stock) VALUES (?, ?, ?, ?)')
      .run(id, name, price, stock);
    return { id, name, price, stock };
  },

  updateStock(id: string, quantity: number): Product | undefined {
    const product = this.getProduct(id);
    if (!product) return undefined;
    const newStock = product.stock + quantity;
    db.prepare('UPDATE products SET stock = ? WHERE id = ?').run(newStock, id);
    return { ...product, stock: newStock };
  },

  listProducts(): Product[] {
    return db.prepare('SELECT * FROM products').all() as Product[];
  }
};

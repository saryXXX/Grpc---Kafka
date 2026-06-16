import Database from 'better-sqlite3';
import { join } from 'path';
import { fileURLToPath } from 'url';
import { dirname } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const dbPath = join(__dirname, '../../user.db');
const db = new Database(dbPath);

// Create table if not exists
db.exec(`
  CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT UNIQUE NOT NULL,
    balance REAL NOT NULL
  )
`);

// Seed function
export function seedUsers() {
  const count = db.prepare('SELECT COUNT(*) as count FROM users').get() as { count: number };
  if (count.count === 0) {
    const insert = db.prepare('INSERT INTO users (id, name, email, balance) VALUES (?, ?, ?, ?)');
    insert.run('usr_1', 'Alice Johnson', 'alice@example.com', 1000.0);
    insert.run('usr_2', 'Bob Smith', 'bob@example.com', 50.0);
    insert.run('usr_3', 'Charlie Brown', 'charlie@example.com', 500.0);
    console.log('User Service: Seeded mock users.');
  }
}

export interface User {
  id: string;
  name: string;
  email: string;
  balance: number;
}

export const dbOperations = {
  getUser(id: string): User | undefined {
    return db.prepare('SELECT * FROM users WHERE id = ?').get(id) as User | undefined;
  },

  createUser(id: string, name: string, email: string, balance: number): User {
    db.prepare('INSERT INTO users (id, name, email, balance) VALUES (?, ?, ?, ?)')
      .run(id, name, email, balance);
    return { id, name, email, balance };
  },

  updateBalance(id: string, amount: number): User | undefined {
    const user = this.getUser(id);
    if (!user) return undefined;
    const newBalance = user.balance + amount;
    db.prepare('UPDATE users SET balance = ? WHERE id = ?').run(newBalance, id);
    return { ...user, balance: newBalance };
  },

  listUsers(): User[] {
    return db.prepare('SELECT * FROM users').all() as User[];
  }
};

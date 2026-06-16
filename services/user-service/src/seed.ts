import Database from 'better-sqlite3';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const dbPath = join(__dirname, '../../user.db');
const db = new Database(dbPath);

console.log('User Service: Seeding database...');

// Drop and recreate table to force a clean slate
db.exec(`
  DROP TABLE IF EXISTS users;
  CREATE TABLE users (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT UNIQUE NOT NULL,
    balance REAL NOT NULL
  );
`);

const insert = db.prepare('INSERT INTO users (id, name, email, balance) VALUES (?, ?, ?, ?)');
insert.run('usr_1', 'Alice Johnson', 'alice@example.com', 1000.0);
insert.run('usr_2', 'Bob Smith', 'bob@example.com', 50.0);
insert.run('usr_3', 'Charlie Brown', 'charlie@example.com', 500.0);

console.log('User Service: Database seeded successfully with 3 users.');
db.close();

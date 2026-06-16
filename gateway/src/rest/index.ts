/**
 * ============================================================================
 * HTTP REST API GATEWAY ROUTER
 * ============================================================================
 * 
 * DESIGN RATIONALE:
 * - Use REST endpoints for traditional resources (Users, Products, Orders) that map
 *   cleanly to standard CRUD verbs (GET for retrieval, POST for creation).
 * - Ideal for clients that need simple, resource-oriented access where caching at the
 *   HTTP level (CDN, Varnish) or route-based security middleware is required.
 * - JSON is used as the universal payload format over HTTP.
 * 
 * PROXY MECHANISM:
 * - Downstream communication maps HTTP requests directly into gRPC calls using the
 *   defined service clients.
 * - Error handlers translate gRPC status codes (e.g. Code 5: NOT_FOUND) into
 *   appropriate HTTP status codes (e.g. 404 Not Found, 500 Internal Server Error).
 * ============================================================================
 */

import { Router } from 'express';
import { userClient, productClient, orderClient } from '../grpc-clients.js';

const router = Router();

// Users REST routes
router.get('/users', (req, res) => {
  userClient.listUsers({}, (err: any, data: any) => {
    if (err) return res.status(500).json({ error: err.details || err.message });
    res.json(data.users || []);
  });
});

router.get('/users/:id', (req, res) => {
  userClient.getUser({ id: req.params.id }, (err: any, data: any) => {
    if (err) {
      if (err.code === 5) return res.status(404).json({ error: 'User not found' });
      return res.status(500).json({ error: err.details || err.message });
    }
    res.json(data);
  });
});

router.post('/users', (req, res) => {
  const { name, email, balance } = req.body;
  userClient.createUser({ name, email, balance: parseFloat(balance) }, (err: any, data: any) => {
    if (err) return res.status(500).json({ error: err.details || err.message });
    res.status(201).json(data);
  });
});

// Products REST routes
router.get('/products', (req, res) => {
  productClient.listProducts({}, (err: any, data: any) => {
    if (err) return res.status(500).json({ error: err.details || err.message });
    res.json(data.products || []);
  });
});

router.get('/products/:id', (req, res) => {
  productClient.getProduct({ id: req.params.id }, (err: any, data: any) => {
    if (err) {
      if (err.code === 5) return res.status(404).json({ error: 'Product not found' });
      return res.status(500).json({ error: err.details || err.message });
    }
    res.json(data);
  });
});

router.post('/products', (req, res) => {
  const { name, price, stock } = req.body;
  productClient.createProduct(
    { name, price: parseFloat(price), stock: parseInt(stock, 10) },
    (err: any, data: any) => {
      if (err) return res.status(500).json({ error: err.details || err.message });
      res.status(201).json(data);
    }
  );
});

// Orders REST routes
router.get('/orders', (req, res) => {
  orderClient.listOrders({}, (err: any, data: any) => {
    if (err) return res.status(500).json({ error: err.details || err.message });
    res.json(data.orders || []);
  });
});

router.get('/orders/:id', (req, res) => {
  orderClient.getOrder({ id: req.params.id }, (err: any, data: any) => {
    if (err) {
      if (err.code === 5) return res.status(404).json({ error: 'Order not found' });
      return res.status(500).json({ error: err.details || err.message });
    }
    res.json(data);
  });
});

router.post('/orders', (req, res) => {
  const { userId, productId, quantity } = req.body;
  orderClient.createOrder(
    { userId, productId, quantity: parseInt(quantity, 10) },
    (err: any, data: any) => {
      if (err) return res.status(400).json({ error: err.details || err.message });
      res.status(201).json(data);
    }
  );
});

export default router;

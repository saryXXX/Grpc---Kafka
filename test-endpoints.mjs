import assert from 'assert';

async function test() {
  console.log('--- STARTING INTEGRATION TESTS ---');

  // 1. Fetch current users
  const usersRes = await fetch('http://localhost:3000/api/users');
  const users = await usersRes.json();
  console.log('Initial Users:', users);
  const alice = users.find(u => u.id === 'usr_1');
  const initialBalance = alice.balance;
  console.log(`Alice Initial Balance: ${initialBalance}`);

  // 2. Fetch current products
  const productsRes = await fetch('http://localhost:3000/api/products');
  const products = await productsRes.json();
  console.log('Initial Products:', products);
  const mouse = products.find(p => p.id === 'prd_1');
  const initialStock = mouse.stock;
  console.log(`Mouse Initial Stock: ${initialStock}`);

  // 3. Create Order (Success Saga Case)
  console.log('\n--- Test Case 1: Placing a valid order (Successful Saga) ---');
  const orderPayload = {
    userId: 'usr_1',
    productId: 'prd_1',
    quantity: 2
  };
  const createOrderRes = await fetch('http://localhost:3000/api/orders', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(orderPayload)
  });
  const newOrder = await createOrderRes.json();
  console.log('Created Order (PENDING):', newOrder);
  const orderId = newOrder.id;

  // Wait for Kafka processing
  console.log('Waiting 3 seconds for Saga event propagation...');
  await new Promise(r => setTimeout(r, 3000));

  // 4. Verify Saga Outcomes
  console.log('\n--- Verifying Saga outcomes ---');
  
  const finalOrderRes = await fetch(`http://localhost:3000/api/orders/${orderId}`);
  const finalOrder = await finalOrderRes.json();
  console.log('Final Order State:', finalOrder);
  assert.strictEqual(finalOrder.status, 'COMPLETED');
  assert.strictEqual(finalOrder.paymentStatus, 'SUCCESS');
  assert.strictEqual(finalOrder.inventoryStatus, 'SUCCESS');

  const finalUserRes = await fetch('http://localhost:3000/api/users/usr_1');
  const finalUser = await finalUserRes.json();
  console.log(`Alice Final Balance: ${finalUser.balance} (expected: ${initialBalance - 99.98})`);
  assert.strictEqual(finalUser.balance, initialBalance - 99.98);

  const finalProductRes = await fetch('http://localhost:3000/api/products/prd_1');
  const finalProduct = await finalProductRes.json();
  console.log(`Mouse Final Stock: ${finalProduct.stock} (expected: ${initialStock - 2})`);
  assert.strictEqual(finalProduct.stock, initialStock - 2);

  // 5. Test Case 2: Failure Case (Insufficient Funds)
  console.log('\n--- Test Case 2: Placing order with insufficient funds (Saga Rollback) ---');
  // Bob (usr_2) has only 50.0 balance. Let's try to buy the UltraWide Monitor (prd_3) which costs 349.99
  const failOrderPayload = {
    userId: 'usr_2',
    productId: 'prd_3',
    quantity: 1
  };
  const createFailOrderRes = await fetch('http://localhost:3000/api/orders', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(failOrderPayload)
  });
  const failOrder = await createFailOrderRes.json();
  console.log('Created Fail Order (PENDING):', failOrder);
  
  console.log('Waiting 3 seconds for Saga failure event propagation...');
  await new Promise(r => setTimeout(r, 3000));

  const finalFailOrderRes = await fetch(`http://localhost:3000/api/orders/${failOrder.id}`);
  const finalFailOrder = await finalFailOrderRes.json();
  console.log('Final Fail Order State:', finalFailOrder);
  assert.strictEqual(finalFailOrder.status, 'FAILED');
  assert.strictEqual(finalFailOrder.paymentStatus, 'FAILED');
  
  // Verify Bob's balance is unchanged (still 50)
  const bobRes = await fetch('http://localhost:3000/api/users/usr_2');
  const bob = await bobRes.json();
  console.log(`Bob Final Balance: ${bob.balance} (expected: 50)`);
  assert.strictEqual(bob.balance, 50);

  // Verify product stock is unchanged (still 10)
  const monitorRes = await fetch('http://localhost:3000/api/products/prd_3');
  const monitor = await monitorRes.json();
  console.log(`Monitor Final Stock: ${monitor.stock} (expected: 10)`);
  assert.strictEqual(monitor.stock, 10);

  console.log('\n--- ALL TESTS PASSED SUCCESSFULLY! ---');
}

test().catch(err => {
  console.error('Test failed:', err);
  process.exit(1);
});

// Create financial database and switch to it
db = db.getSiblingDB('financial');

// Create transactions collection
db.createCollection('transactions');

// Create user for the financial database
db.createUser({
  user: 'financial_user',
  pwd: 'financial_pass',
  roles: [
    { role: 'readWrite', db: 'financial' }
  ]
});

// Insert sample data
db.transactions.insertMany([
  {
    transaction_id: 'T1001',
    account_id: 'A1001',
    amount: 1000.00,
    type: 'deposit',
    timestamp: new Date()
  },
  {
    transaction_id: 'T1002',
    account_id: 'A1002',
    amount: 500.50,
    type: 'withdrawal',
    timestamp: new Date()
  }
]);

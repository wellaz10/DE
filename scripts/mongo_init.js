// MongoDB script to initialize the financial_docs database with a transactions collection and sample data
db = db.getSiblingDB('financial_docs');
db.createCollection('transactions');
db.transactions.insertMany([
  {
    account_id: 201,
    amount: 1200.50,
    currency: 'USD',
    transaction_time: new Date('2025-08-01T11:00:00Z'),
    description: 'Wire transfer'
  },
  {
    account_id: 202,
    amount: -75.00,
    currency: 'USD',
    transaction_time: new Date('2025-08-02T13:00:00Z'),
    description: 'Grocery shopping'
  },
  {
    account_id: 201,
    amount: -300.00,
    currency: 'USD',
    transaction_time: new Date('2025-08-03T10:00:00Z'),
    description: 'Car repair'
  },
  {
    account_id: 203,
    amount: 800.00,
    currency: 'EUR',
    transaction_time: new Date('2025-08-04T15:00:00Z'),
    description: 'Bonus'
  }
]);

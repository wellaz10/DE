# ETL Architecture Documentation

## Overview
This document details the ETL (Extract, Transform, Load) architecture implemented in the Financial Data Warehouse system.

## System Components

### 1. Data Sources
#### MongoDB
- Collection: financial_docs.transactions
- Data: Raw financial transactions
- Connection: URI-based with authentication
- Frequency: Real-time updates

#### PostgreSQL Source
- Database: financial_source
- Tables: transactions, customers
- Connection: Standard PostgreSQL
- Frequency: Regular CRUD operations

### 2. ETL Pipeline Components

#### Extraction Layer
```python
# MongoDB Extraction
extract_from_mongo():
  - Connect to MongoDB
  - Extract transactions
  - Convert to standard format
  - Handle ObjectId conversion

# PostgreSQL Extraction
extract_from_postgres():
  - Connect to source database
  - Execute SQL queries
  - Convert to standard format
```

#### Transformation Layer
```python
transform_data():
  - Standardize data formats
  - Clean and validate data
  - Apply business rules
  - Generate dimension keys
  - Prepare for star schema
```

#### Loading Layer
```python
load_to_warehouse():
  - Update dimension tables
  - Insert fact records
  - Maintain referential integrity
  - Track lineage
  - Apply governance rules
```

### 3. Real-time Processing

#### Transaction Simulator
- Generates sample transactions
- Configurable frequency
- Multiple transaction types
- Various currencies

#### Redis Stream Processing
- Stream-based architecture
- Consumer groups for scaling
- At-least-once delivery
- Real-time metrics

#### Analytics Store
- Real-time transaction table
- Metrics calculation
- Trend analysis
- Performance monitoring

## Data Flow

### Batch Processing
1. Airflow triggers ETL DAG
2. Extract data from sources
3. Transform and standardize
4. Load into warehouse
5. Run quality checks
6. Apply governance policies
7. Send notifications

### Real-time Processing
1. Simulator generates transactions
2. Redis streams data
3. Processor consumes stream
4. Update real-time tables
5. Calculate metrics
6. Archive old data

## Star Schema Design

### Dimension Tables
1. dim_time
   - Time-based analysis
   - Calendar hierarchies
   - Period calculations

2. dim_customer
   - Customer information
   - Segmentation
   - Contact details

3. dim_transaction_type
   - Transaction categories
   - Risk levels
   - Business rules

4. dim_currency
   - Currency codes
   - Exchange rates
   - Rate history

5. dim_status
   - Status tracking
   - State transitions
   - Final states

### Fact Table
- fact_transactions
  - Transaction details
  - Foreign keys
  - Measures
  - Audit fields

## Data Quality Framework

### Check Types
1. Null Validation
2. Referential Integrity
3. Value Ranges
4. Data Freshness
5. Duplicates

### Implementation
```python
class DataQualityCheck:
  - run_check()
  - check_null_values()
  - check_referential_integrity()
  - check_value_ranges()
  - check_data_freshness()
  - check_duplicates()
```

## Data Governance

### Components
1. Data Lineage
   - Source tracking
   - Transformation history
   - Loading details

2. Access Audit
   - User tracking
   - Query logging
   - IP recording

3. Retention Policies
   - Retention periods
   - Archival rules
   - Data cleanup

4. Data Classification
   - Sensitivity levels
   - Encryption rules
   - Masking policies

### Implementation
```python
class DataGovernance:
  - track_lineage()
  - log_data_access()
  - apply_data_retention()
  - mask_sensitive_data()
  - encrypt_sensitive_data()
```

## Performance Considerations

### Optimization Techniques
1. Indexed queries
2. Batch processing
3. Parallel execution
4. Memory management
5. Connection pooling

### Monitoring Points
1. ETL duration
2. Transform time
3. Load performance
4. Quality check speed
5. Stream processing lag

## Security Measures

### Data Protection
1. Encryption at rest
2. Secure connections
3. Data masking
4. Access control

### Audit Trail
1. Access logging
2. Change tracking
3. Error recording
4. Security events

## Scaling Considerations

### Horizontal Scaling
1. Multiple processors
2. Distributed storage
3. Load balancing
4. Failover support

### Vertical Scaling
1. Resource allocation
2. Memory optimization
3. CPU utilization
4. Storage management

## Error Handling

### Types of Errors
1. Connection failures
2. Data validation
3. Transform errors
4. Load failures
5. Quality check fails

### Recovery Procedures
1. Automatic retry
2. Manual intervention
3. Rollback support
4. Error notification

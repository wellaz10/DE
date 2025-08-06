# Data Governance and Security Guide

## Data Classification

### Sensitivity Levels

1. **PUBLIC**
   - General information
   - No restrictions
   - Example: Transaction counts

2. **INTERNAL**
   - Business data
   - Employee access only
   - Example: Aggregate amounts

3. **CONFIDENTIAL**
   - Sensitive data
   - Authorized access
   - Example: Customer emails

4. **RESTRICTED**
   - Critical data
   - Limited access
   - Example: Account numbers

### Field Classifications

```sql
-- Sample classifications
INSERT INTO data_classification 
(table_name, column_name, sensitivity_level, requires_encryption, requires_masking)
VALUES 
('dim_customer', 'customer_email', 'CONFIDENTIAL', TRUE, TRUE),
('dim_customer', 'customer_id', 'CONFIDENTIAL', TRUE, FALSE),
('fact_transactions', 'transaction_amount', 'CONFIDENTIAL', TRUE, FALSE);
```

## Data Retention

### Retention Periods

1. **Transaction Data**
   - Active data: 90 days
   - Archive: 7 years
   - Final deletion: After 7 years

2. **Customer Data**
   - Active: While account active
   - Archive: 5 years after closure
   - Subject to right to be forgotten

3. **Audit Logs**
   - Active: 90 days
   - Archive: 1 year
   - Compliance reports: 7 years

### Implementation

```sql
-- Sample retention policies
INSERT INTO data_retention_policies 
(table_name, retention_period, archive_table)
VALUES 
('fact_transactions', INTERVAL '7 years', 'fact_transactions_archive'),
('realtime_transactions', INTERVAL '90 days', 'realtime_transactions_archive'),
('data_quality_results', INTERVAL '1 year', 'data_quality_results_archive');
```

## Data Lineage

### Tracking Points

1. **Source Systems**
   - MongoDB transactions
   - PostgreSQL records
   - Real-time events

2. **Transformations**
   - Data cleaning
   - Format conversion
   - Business rules

3. **Loading**
   - Dimension updates
   - Fact insertions
   - Archive operations

### Implementation

```sql
-- Sample lineage query
SELECT 
    source_system,
    target_table,
    operation_type,
    record_count,
    operation_timestamp
FROM data_lineage
WHERE operation_timestamp >= CURRENT_DATE - INTERVAL '1 day'
ORDER BY operation_timestamp DESC;
```

## Access Control

### User Roles

1. **Viewer**
   - Read-only access
   - Public data only
   - Basic reporting

2. **Analyst**
   - Read access
   - Internal data
   - Advanced reporting

3. **Data Steward**
   - Read/Write access
   - Confidential data
   - Quality management

4. **Administrator**
   - Full access
   - All data levels
   - System management

### Implementation

```sql
-- Sample role creation
CREATE ROLE viewer;
GRANT SELECT ON public_views TO viewer;

CREATE ROLE analyst;
GRANT SELECT ON internal_tables TO analyst;

CREATE ROLE data_steward;
GRANT ALL ON quality_tables TO data_steward;

CREATE ROLE administrator;
GRANT ALL ON ALL TABLES TO administrator;
```

## Audit Trail

### Tracked Actions

1. **Data Access**
   - Query execution
   - Data retrieval
   - Report generation

2. **Data Changes**
   - Inserts
   - Updates
   - Deletions

3. **System Changes**
   - Configuration
   - Schema updates
   - Role changes

### Implementation

```sql
-- Sample audit query
SELECT 
    user_id,
    accessed_table,
    operation_type,
    access_timestamp,
    client_ip
FROM data_access_audit
WHERE access_timestamp >= CURRENT_TIMESTAMP - INTERVAL '1 hour'
ORDER BY access_timestamp DESC;
```

## Data Protection

### Encryption

1. **At Rest**
   - Database encryption
   - File system encryption
   - Backup encryption

2. **In Transit**
   - TLS connections
   - Secure protocols
   - VPN access

3. **Application Level**
   - Field encryption
   - Hashing
   - Masking

### Implementation

```python
def encrypt_sensitive_data(data):
    """
    Encrypt sensitive data based on classification
    """
    # Get encryption rules
    cursor.execute("""
        SELECT table_name, column_name 
        FROM data_classification 
        WHERE requires_encryption = TRUE
    """)
    
    # Apply encryption
    for table, column in cursor.fetchall():
        if table in data and column in data[table]:
            value = str(data[table][column])
            # Use proper encryption in production
            data[table][column] = encrypt_value(value)
    
    return data
```

## Compliance Requirements

### GDPR

1. **Right to Access**
   - Data retrieval
   - Format conversion
   - Timely response

2. **Right to be Forgotten**
   - Data deletion
   - Archive cleanup
   - Audit trail

3. **Data Portability**
   - Export functionality
   - Standard formats
   - Complete datasets

### Implementation

```sql
-- Sample GDPR data retrieval
SELECT 
    c.customer_id,
    c.customer_email,
    c.customer_name,
    t.transaction_date,
    t.transaction_amount
FROM dim_customer c
LEFT JOIN fact_transactions t ON c.customer_key = t.customer_key
WHERE c.customer_id = ?;

-- Sample right to be forgotten
BEGIN;
    -- Archive customer data
    INSERT INTO customer_deletion_log
    SELECT *, CURRENT_TIMESTAMP, 'GDPR request'
    FROM dim_customer
    WHERE customer_id = ?;
    
    -- Delete customer data
    DELETE FROM dim_customer
    WHERE customer_id = ?;
COMMIT;
```

## Security Incident Response

### Process

1. **Detection**
   - Monitoring alerts
   - Audit review
   - User reports

2. **Assessment**
   - Impact analysis
   - Data exposure
   - System integrity

3. **Response**
   - Containment
   - Investigation
   - Recovery

4. **Reporting**
   - Internal notification
   - External reporting
   - Documentation

### Implementation

```sql
-- Sample security incident logging
INSERT INTO security_incidents
(incident_type, detection_time, affected_systems, description, severity)
VALUES
('Unauthorized Access', CURRENT_TIMESTAMP, 'data_warehouse',
 'Multiple failed login attempts detected', 'HIGH');
```

## Regular Reviews

### Schedule

1. **Weekly**
   - Access logs
   - Failed attempts
   - Data quality

2. **Monthly**
   - Role assignments
   - Policy compliance
   - Retention rules

3. **Quarterly**
   - Security audit
   - Performance review
   - Policy updates

### Implementation

```sql
-- Sample review queries
-- Weekly access review
SELECT 
    user_id,
    COUNT(*) as access_count,
    COUNT(DISTINCT accessed_table) as tables_accessed
FROM data_access_audit
WHERE access_timestamp >= CURRENT_DATE - INTERVAL '7 days'
GROUP BY user_id
ORDER BY access_count DESC;

-- Monthly policy compliance
SELECT 
    dc.table_name,
    dc.column_name,
    dc.sensitivity_level,
    COUNT(da.audit_id) as access_count
FROM data_classification dc
LEFT JOIN data_access_audit da ON dc.table_name = da.accessed_table
WHERE da.access_timestamp >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY dc.table_name, dc.column_name, dc.sensitivity_level
ORDER BY access_count DESC;
```

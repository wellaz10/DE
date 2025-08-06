# Financial Data Warehouse ETL System

## Overview
This project implements a comprehensive financial data warehouse system with real-time data processing capabilities, robust ETL pipelines, and strong data governance controls.

## Architecture
```
Financial Data Warehouse System
├── Data Sources
│   ├── MongoDB (Document Store)
│   │   └── Financial Transactions
│   └── PostgreSQL (Relational)
│       └── Customer Transactions
├── Data Pipeline
│   ├── Batch ETL (Airflow)
│   │   ├── Extraction
│   │   ├── Transformation
│   │   └── Loading
│   └── Real-time Processing
│       ├── Transaction Simulator
│       ├── Redis Stream
│       └── Real-time Analytics
├── Data Warehouse (PostgreSQL)
│   ├── Dimension Tables
│   │   ├── Time
│   │   ├── Customer
│   │   ├── Transaction Type
│   │   ├── Currency
│   │   └── Status
│   └── Fact Tables
│       └── Transactions
└── Governance & Quality
    ├── Data Quality Checks
    ├── Data Lineage
    ├── Access Audit
    └── Retention Policies
```

## Prerequisites
- Docker and Docker Compose
- Git
- SMTP server for email notifications
- Minimum 8GB RAM
- 20GB free disk space

## Setup Instructions

1. Clone the repository:
```bash
git clone <repository-url>
cd dockering
```

2. Set up environment variables:
```bash
cp .env.example .env
```
Edit `.env` file with your configurations:
```env
POSTGRES_USER=your_user
POSTGRES_PASSWORD=your_password
AIRFLOW_SMTP_HOST=your_smtp_host
AIRFLOW_SMTP_USER=your_email
AIRFLOW_SMTP_PASSWORD=your_password
AIRFLOW_SMTP_PORT=587
AIRFLOW_SMTP_MAIL_FROM=your_email
```

3. Create required directories:
```bash
mkdir -p airflow/logs airflow/config airflow/etl
```

4. Build and start the containers:
```bash
docker-compose build
docker-compose up -d
```

5. Access the services:
- Airflow UI: http://localhost:8080 (admin/admin)
- MongoDB: localhost:27017
- PostgreSQL Warehouse: localhost:5433
- Redis: localhost:6379

## Usage Guidelines

### ETL Pipeline

1. **Batch Processing**
- The ETL pipeline runs automatically every 5 minutes
- Monitor through Airflow UI
- Check data quality results in `data_quality_results` table
- View lineage in `data_lineage` table

2. **Real-time Processing**
- Real-time transactions visible in `realtime_transactions` table
- Monitor metrics in `realtime_metrics` table
- Stream status viewable through Redis CLI

### Data Access
1. Query the warehouse using standard SQL through PostgreSQL client
2. Follow data classification policies:
   - PUBLIC: Freely accessible
   - INTERNAL: Business users only
   - CONFIDENTIAL: Authorized personnel
   - RESTRICTED: Strict access control

### Adding New Data Sources
1. Create extraction module in `etl_pipeline.py`
2. Update dimension tables as needed
3. Modify transformation logic
4. Add data quality checks
5. Update data governance rules

## Maintenance Procedures

### Daily Tasks
1. Monitor Airflow DAG status
2. Check data quality results
3. Review error logs
4. Verify real-time processing metrics

### Weekly Tasks
1. Review data access audit logs
2. Check disk space usage
3. Verify backup completion
4. Monitor performance metrics

### Monthly Tasks
1. Review and update data retention policies
2. Audit data access patterns
3. Update data classifications if needed
4. Check for system updates

### Quarterly Tasks
1. Full system backup
2. Performance optimization
3. Security audit
4. Update documentation

### Error Recovery
1. Pipeline Failures
   ```bash
   # Check logs
   docker-compose logs airflow-scheduler
   
   # Restart failed tasks in Airflow UI
   
   # Clear task instance if needed
   docker-compose exec airflow-scheduler airflow tasks clear financial_etl_pipeline -t run_etl_pipeline
   ```

2. Data Quality Issues
   ```bash
   # Check quality results
   SELECT * FROM data_quality_results 
   WHERE passed = FALSE 
   ORDER BY check_timestamp DESC;
   
   # Rerun quality checks
   docker-compose exec airflow-scheduler airflow tasks clear financial_etl_pipeline -t run_quality_checks
   ```

## Troubleshooting

### Common Issues

1. **Pipeline Failures**
   - Check Airflow logs
   - Verify source system connectivity
   - Ensure sufficient disk space
   - Validate data format changes

2. **Real-time Processing Issues**
   - Check Redis connection
   - Verify simulator status
   - Monitor processor logs
   - Check available memory

3. **Data Quality Failures**
   - Review quality check results
   - Verify source data integrity
   - Check transformation logic
   - Validate business rules

4. **Performance Issues**
   - Monitor system resources
   - Check query performance
   - Review index usage
   - Optimize slow queries

## Security

### Access Control
- Use role-based access control (RBAC)
- Implement least privilege principle
- Regular access review
- Audit trail monitoring

### Data Protection
- Encryption at rest
- Data masking for sensitive fields
- Secure connections (TLS)
- Regular security updates

## Backup and Recovery

### Backup Schedule
- Daily incremental backups
- Weekly full backups
- Monthly archives
- Quarterly system snapshots

### Recovery Procedures
1. Stop affected services
2. Restore from backup
3. Verify data integrity
4. Resume operations

## Sample Queries

### Transaction Analysis

1. **Daily Transaction Volume and Amount**
```sql
SELECT 
    d.full_date,
    COUNT(*) as transaction_count,
    SUM(f.amount) as total_amount,
    AVG(f.amount) as avg_transaction_size
FROM fact_transactions f
JOIN dim_dates d ON f.date_key = d.date_key
GROUP BY d.full_date
ORDER BY d.full_date DESC
LIMIT 7;
```

2. **Account Performance Analysis**
```sql
SELECT 
    a.account_id,
    a.account_type,
    COUNT(*) as total_transactions,
    SUM(CASE WHEN f.amount > 0 THEN f.amount ELSE 0 END) as total_deposits,
    SUM(CASE WHEN f.amount < 0 THEN ABS(f.amount) ELSE 0 END) as total_withdrawals,
    SUM(f.amount) as net_flow
FROM fact_transactions f
JOIN dim_accounts a ON f.account_key = a.account_key
GROUP BY a.account_id, a.account_type
ORDER BY total_transactions DESC;
```

3. **Source System Comparison**
```sql
SELECT 
    f.source_system,
    d.quarter,
    COUNT(*) as transaction_count,
    SUM(f.amount) as total_amount,
    COUNT(DISTINCT f.account_key) as unique_accounts
FROM fact_transactions f
JOIN dim_dates d ON f.date_key = d.date_key
GROUP BY f.source_system, d.quarter
ORDER BY d.quarter, f.source_system;
```

### Time-based Analysis

1. **Weekend vs Weekday Activity**
```sql
SELECT 
    d.is_weekend,
    COUNT(*) as transaction_count,
    AVG(f.amount) as avg_amount,
    COUNT(DISTINCT f.account_key) as active_accounts
FROM fact_transactions f
JOIN dim_dates d ON f.date_key = d.date_key
GROUP BY d.is_weekend;
```

2. **Monthly Trends by Account Type**
```sql
SELECT 
    d.year,
    d.month,
    a.account_type,
    COUNT(*) as transaction_count,
    SUM(f.amount) as total_amount
FROM fact_transactions f
JOIN dim_dates d ON f.date_key = d.date_key
JOIN dim_accounts a ON f.account_key = a.account_key
GROUP BY d.year, d.month, a.account_type
ORDER BY d.year, d.month, total_amount DESC;
```

### Account Insights

1. **Top 10 Most Active Accounts**
```sql
SELECT 
    a.account_id,
    a.account_type,
    a.current_balance,
    COUNT(*) as transaction_count,
    SUM(f.amount) as total_flow,
    MIN(d.full_date) as first_transaction,
    MAX(d.full_date) as last_transaction
FROM fact_transactions f
JOIN dim_accounts a ON f.account_key = a.account_key
JOIN dim_dates d ON f.date_key = d.date_key
GROUP BY a.account_id, a.account_type, a.current_balance
ORDER BY transaction_count DESC
LIMIT 10;
```

2. **Account Balance Changes**
```sql
WITH daily_changes AS (
    SELECT 
        d.full_date,
        f.account_key,
        SUM(f.amount) as daily_change
    FROM fact_transactions f
    JOIN dim_dates d ON f.date_key = d.date_key
    GROUP BY d.full_date, f.account_key
)
SELECT 
    a.account_id,
    d.full_date,
    daily_change,
    SUM(daily_change) OVER (
        PARTITION BY a.account_id 
        ORDER BY d.full_date
    ) as running_balance
FROM daily_changes dc
JOIN dim_accounts a ON dc.account_key = a.account_key
JOIN dim_dates d ON dc.full_date = d.full_date
ORDER BY a.account_id, d.full_date;
```

### Quality Monitoring

1. **Transaction Patterns for Anomaly Detection**
```sql
WITH account_stats AS (
    SELECT 
        account_key,
        AVG(amount) as avg_amount,
        STDDEV(amount) as stddev_amount
    FROM fact_transactions
    GROUP BY account_key
)
SELECT 
    a.account_id,
    f.transaction_id,
    f.amount,
    s.avg_amount,
    s.stddev_amount,
    d.full_date
FROM fact_transactions f
JOIN account_stats s ON f.account_key = s.account_key
JOIN dim_accounts a ON f.account_key = a.account_key
JOIN dim_dates d ON f.date_key = d.date_key
WHERE ABS(f.amount - s.avg_amount) > 2 * s.stddev_amount
ORDER BY d.full_date DESC;
```

These queries demonstrate the power and flexibility of our dimensional schema, enabling:
- Transaction volume and pattern analysis
- Account behavior tracking
- Time-based trend analysis
- System performance monitoring
- Anomaly detection
- Balance tracking and reconciliation

## Support and Contacts
- Technical Issues: tech-support@example.com
- Data Governance: data-gov@example.com
- Security: security@example.com
"# DE" 

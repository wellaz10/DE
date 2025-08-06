"""
Data governance policies and enforcement for financial data warehouse
"""
import logging
import psycopg2
from datetime import datetime
import hashlib
import json
import os
import time
from typing import Dict, Any, List

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('data_governance')

def get_warehouse_conn():
    """Get data warehouse connection"""
    try:
        return psycopg2.connect(
            dbname='financial_warehouse',
            user='postgres',
            password='wellaz',
            host='postgres_warehouse',
            port=5432
        )
    except psycopg2.Error as e:
        logger.error(f"Failed to connect to warehouse database: {str(e)}")
        raise

class DataGovernance:
    def __init__(self):
        """Initialize DataGovernance with retries"""
        max_retries = 3
        retry_delay = 5  # seconds
        
        for attempt in range(max_retries):
            try:
                self.conn = get_warehouse_conn()
                self.setup_governance_tables()
                break
            except psycopg2.Error as e:
                if attempt < max_retries - 1:
                    logger.warning(f"Connection attempt {attempt + 1} failed: {str(e)}")
                    time.sleep(retry_delay)
                else:
                    logger.error("All connection attempts failed")
                    raise
    
    def setup_governance_tables(self):
        """Set up tables for data governance"""
        try:
            cursor = self.conn.cursor()
            
            # Data lineage tracking
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS data_lineage (
                    lineage_id SERIAL PRIMARY KEY,
                    source_system VARCHAR(50) NOT NULL,
                    target_table VARCHAR(100) NOT NULL,
                    operation_type VARCHAR(20) NOT NULL,
                    record_count INT NOT NULL,
                    operation_timestamp TIMESTAMP NOT NULL,
                    batch_id VARCHAR(50),
                    created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                
                CREATE INDEX IF NOT EXISTS idx_lineage_source 
                ON data_lineage(source_system, operation_timestamp);
            """)
            
            # Data access audit
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS data_access_audit (
                    audit_id SERIAL PRIMARY KEY,
                    user_id VARCHAR(50) NOT NULL,
                    accessed_table VARCHAR(100) NOT NULL,
                    operation_type VARCHAR(20) NOT NULL,
                    access_timestamp TIMESTAMP NOT NULL,
                    query_text TEXT,
                    client_ip VARCHAR(50),
                    created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                
                CREATE INDEX IF NOT EXISTS idx_audit_user 
                ON data_access_audit(user_id, access_timestamp);
            """)
            
            # Data retention policies
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS data_retention_policies (
                    policy_id SERIAL PRIMARY KEY,
                    table_name VARCHAR(100) NOT NULL,
                    retention_period INTERVAL NOT NULL,
                    archive_table VARCHAR(100),
                    is_active BOOLEAN DEFAULT TRUE,
                    created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    modified_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)
            
            # Data classification
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS data_classification (
                    classification_id SERIAL PRIMARY KEY,
                    table_name VARCHAR(100) NOT NULL,
                    column_name VARCHAR(100) NOT NULL,
                    sensitivity_level VARCHAR(20) NOT NULL,
                    requires_encryption BOOLEAN DEFAULT FALSE,
                    requires_masking BOOLEAN DEFAULT FALSE,
                    created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    CHECK (sensitivity_level IN ('PUBLIC', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'))
                );
            """)
            
            # Insert default data classifications
            cursor.execute("""
                INSERT INTO data_classification 
                (table_name, column_name, sensitivity_level, requires_encryption, requires_masking)
                VALUES 
                ('dim_customer', 'customer_email', 'CONFIDENTIAL', TRUE, TRUE),
                ('dim_customer', 'customer_id', 'CONFIDENTIAL', TRUE, FALSE),
                ('fact_transactions', 'transaction_amount', 'CONFIDENTIAL', TRUE, FALSE)
                ON CONFLICT DO NOTHING;
            """)
            
            # Insert default retention policies
            cursor.execute("""
                INSERT INTO data_retention_policies 
                (table_name, retention_period, archive_table)
                VALUES 
                ('fact_transactions', INTERVAL '7 years', 'fact_transactions_archive'),
                ('realtime_transactions', INTERVAL '90 days', 'realtime_transactions_archive'),
                ('data_quality_results', INTERVAL '1 year', 'data_quality_results_archive')
                ON CONFLICT DO NOTHING;
            """)
            
            self.conn.commit()
            
        except Exception as e:
            logger.error(f"Error setting up governance tables: {str(e)}")
            self.conn.rollback()
        finally:
            cursor.close()
    
    def track_lineage(self, source_system: str, target_table: str, 
                     operation_type: str, record_count: int, batch_id: str = None):
        """Track data lineage"""
        try:
            cursor = self.conn.cursor()
            cursor.execute("""
                INSERT INTO data_lineage 
                (source_system, target_table, operation_type, record_count, 
                 operation_timestamp, batch_id)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (
                source_system, target_table, operation_type, record_count,
                datetime.now(), batch_id
            ))
            self.conn.commit()
        except Exception as e:
            logger.error(f"Error tracking lineage: {str(e)}")
            self.conn.rollback()
        finally:
            cursor.close()
    
    def log_data_access(self, user_id: str, table: str, operation: str, 
                       query: str = None, client_ip: str = None):
        """Log data access"""
        try:
            cursor = self.conn.cursor()
            cursor.execute("""
                INSERT INTO data_access_audit 
                (user_id, accessed_table, operation_type, access_timestamp, 
                 query_text, client_ip)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (
                user_id, table, operation, datetime.now(), query, client_ip
            ))
            self.conn.commit()
        except Exception as e:
            logger.error(f"Error logging data access: {str(e)}")
            self.conn.rollback()
        finally:
            cursor.close()
    
    def apply_data_retention(self):
        """Apply data retention policies"""
        try:
            cursor = self.conn.cursor()
            
            # Get active retention policies
            cursor.execute("""
                SELECT table_name, retention_period, archive_table 
                FROM data_retention_policies 
                WHERE is_active = TRUE
            """)
            
            policies = cursor.fetchall()
            for table, retention_period, archive_table in policies:
                # Move expired data to archive
                cursor.execute(f"""
                    INSERT INTO {archive_table}
                    SELECT * FROM {table}
                    WHERE created_date < CURRENT_TIMESTAMP - %s::interval
                """, (retention_period,))
                
                # Delete expired data from source
                cursor.execute(f"""
                    DELETE FROM {table}
                    WHERE created_date < CURRENT_TIMESTAMP - %s::interval
                """, (retention_period,))
            
            self.conn.commit()
            
        except Exception as e:
            logger.error(f"Error applying retention policies: {str(e)}")
            self.conn.rollback()
        finally:
            cursor.close()
    
    def mask_sensitive_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Mask sensitive data based on classification"""
        try:
            cursor = self.conn.cursor()
            cursor.execute("""
                SELECT table_name, column_name, sensitivity_level
                FROM data_classification 
                WHERE requires_masking = TRUE
            """)
            
            mask_rules = cursor.fetchall()
            masked_data = data.copy()
            
            for table, column, sensitivity in mask_rules:
                if table in masked_data and column in masked_data[table]:
                    value = str(masked_data[table][column])
                    if sensitivity == 'RESTRICTED':
                        # Completely mask restricted data
                        masked_data[table][column] = '*' * len(value)
                    elif sensitivity == 'CONFIDENTIAL':
                        # Mask all but last 4 characters for confidential data
                        masked_data[table][column] = '*' * (len(value) - 4) + value[-4:]
                    elif sensitivity == 'INTERNAL':
                        # Mask middle portion for internal data
                        if len(value) > 8:
                            masked_data[table][column] = value[:4] + '*' * (len(value) - 8) + value[-4:]
            
            return masked_data
            
        except Exception as e:
            logger.error(f"Error masking sensitive data: {str(e)}")
            return data
        finally:
            cursor.close()
    
    def encrypt_sensitive_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Encrypt sensitive data based on classification"""
        try:
            cursor = self.conn.cursor()
            cursor.execute("""
                SELECT table_name, column_name 
                FROM data_classification 
                WHERE requires_encryption = TRUE
            """)
            
            encrypt_rules = cursor.fetchall()
            encrypted_data = data.copy()
            
            for table, column in encrypt_rules:
                if table in encrypted_data and column in encrypted_data[table]:
                    value = str(encrypted_data[table][column])
                    # Simple hash for demonstration (use proper encryption in production)
                    encrypted_data[table][column] = hashlib.sha256(
                        value.encode()
                    ).hexdigest()
            
            return encrypted_data
            
        except Exception as e:
            logger.error(f"Error encrypting sensitive data: {str(e)}")
            return data
        finally:
            cursor.close()
    
    def check_data_quality(self, table_name: str, data: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Perform data quality checks on the input data"""
        quality_metrics = {
            'total_records': len(data),
            'null_counts': {},
            'unique_counts': {},
            'min_values': {},
            'max_values': {},
            'failed_validations': []
        }
        
        try:
            # Get columns to check from data classification
            cursor = self.conn.cursor()
            cursor.execute("""
                SELECT column_name, sensitivity_level
                FROM data_classification
                WHERE table_name = %s
            """, (table_name,))
            
            columns_to_check = cursor.fetchall()
            
            for record in data:
                for column, sensitivity in columns_to_check:
                    if column in record:
                        value = record[column]
                        
                        # Track null values
                        if value is None:
                            quality_metrics['null_counts'][column] = \
                                quality_metrics['null_counts'].get(column, 0) + 1
                        
                        # Track unique values
                        if column not in quality_metrics['unique_counts']:
                            quality_metrics['unique_counts'][column] = set()
                        quality_metrics['unique_counts'][column].add(str(value))
                        
                        # Track min/max for numeric values
                        if isinstance(value, (int, float)):
                            if column not in quality_metrics['min_values']:
                                quality_metrics['min_values'][column] = value
                                quality_metrics['max_values'][column] = value
                            else:
                                quality_metrics['min_values'][column] = min(
                                    quality_metrics['min_values'][column], value
                                )
                                quality_metrics['max_values'][column] = max(
                                    quality_metrics['max_values'][column], value
                                )
            
            # Convert unique value sets to counts
            for column in quality_metrics['unique_counts']:
                quality_metrics['unique_counts'][column] = len(
                    quality_metrics['unique_counts'][column]
                )
            
            # Log quality metrics
            logger.info(f"Data quality metrics for {table_name}: {json.dumps(quality_metrics)}")
            
            return quality_metrics
            
        except Exception as e:
            logger.error(f"Error performing data quality checks: {str(e)}")
            raise
        finally:
            if cursor:
                cursor.close()

    def __del__(self):
        """Close connection when object is destroyed"""
        if hasattr(self, 'conn'):
            self.conn.close()

import os
import psycopg2
from psycopg2 import sql
from datetime import datetime

class DataGovernance:
    def __init__(self):
        """Initialize DataGovernance with warehouse database connection"""
        try:
            self.conn = psycopg2.connect(
                dbname='financial_warehouse',
                user='postgres',
                password='postgres',
                host='postgres_warehouse'
            )
            self.cursor = self.conn.cursor()
            self._ensure_tables_exist()
            print("Successfully connected to warehouse database")
        except Exception as e:
            print(f"Error connecting to warehouse database: {str(e)}")
            raise
            
    def _ensure_tables_exist(self):
        """Ensure required tables exist in the warehouse"""
        try:
            # Create batch_transactions table
            self.cursor.execute("""
                CREATE TABLE IF NOT EXISTS batch_transactions (
                    batch_id SERIAL PRIMARY KEY,
                    start_time TIMESTAMP,
                    end_time TIMESTAMP,
                    source_system VARCHAR(50),
                    records_processed INTEGER,
                    status VARCHAR(20),
                    error_message TEXT
                );
            """)
            
            # Create data_quality_metrics table
            self.cursor.execute("""
                CREATE TABLE IF NOT EXISTS data_quality_metrics (
                    metric_id SERIAL PRIMARY KEY,
                    batch_id INTEGER REFERENCES batch_transactions(batch_id),
                    metric_name VARCHAR(50),
                    metric_value FLOAT,
                    measurement_time TIMESTAMP
                );
            """)
            
            # Create data_lineage table
            self.cursor.execute("""
                CREATE TABLE IF NOT EXISTS data_lineage (
                    lineage_id SERIAL PRIMARY KEY,
                    batch_id INTEGER REFERENCES batch_transactions(batch_id),
                    source_table VARCHAR(50),
                    target_table VARCHAR(50),
                    transformation_type VARCHAR(50),
                    transformation_time TIMESTAMP
                );
            """)
            
            self.conn.commit()
            print("Successfully created governance tables")
        except Exception as e:
            print(f"Error creating tables: {str(e)}")
            self.conn.rollback()
            raise
            
    def start_batch(self, source_system):
        """Record the start of a new batch process"""
        try:
            self.cursor.execute("""
                INSERT INTO batch_transactions (start_time, source_system, status)
                VALUES (NOW(), %s, 'STARTED')
                RETURNING batch_id;
            """, (source_system,))
            batch_id = self.cursor.fetchone()[0]
            self.conn.commit()
            return batch_id
        except Exception as e:
            self.conn.rollback()
            raise
            
    def end_batch(self, batch_id, records_processed, status='COMPLETED', error_message=None):
        """Record the end of a batch process"""
        try:
            self.cursor.execute("""
                UPDATE batch_transactions
                SET end_time = NOW(),
                    records_processed = %s,
                    status = %s,
                    error_message = %s
                WHERE batch_id = %s;
            """, (records_processed, status, error_message, batch_id))
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            raise
            
    def record_data_quality(self, batch_id, metric_name, metric_value):
        """Record a data quality metric"""
        try:
            self.cursor.execute("""
                INSERT INTO data_quality_metrics 
                (batch_id, metric_name, metric_value, measurement_time)
                VALUES (%s, %s, %s, NOW());
            """, (batch_id, metric_name, metric_value))
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            raise
            
    def record_lineage(self, batch_id, source_table, target_table, transformation_type):
        """Record data lineage information"""
        try:
            self.cursor.execute("""
                INSERT INTO data_lineage
                (batch_id, source_table, target_table, transformation_type, transformation_time)
                VALUES (%s, %s, %s, %s, NOW());
            """, (batch_id, source_table, target_table, transformation_type))
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            raise
            
    def get_batch_status(self, batch_id=None, limit=10):
        """Get status of batch processes"""
        try:
            if batch_id:
                self.cursor.execute("""
                    SELECT batch_id, start_time, end_time, source_system, 
                           records_processed, status, error_message
                    FROM batch_transactions
                    WHERE batch_id = %s;
                """, (batch_id,))
            else:
                self.cursor.execute("""
                    SELECT batch_id, start_time, end_time, source_system, 
                           records_processed, status, error_message
                    FROM batch_transactions
                    ORDER BY start_time DESC
                    LIMIT %s;
                """, (limit,))
            
            columns = ['batch_id', 'start_time', 'end_time', 'source_system', 
                      'records_processed', 'status', 'error_message']
            return [dict(zip(columns, row)) for row in self.cursor.fetchall()]
        except Exception as e:
            print(f"Error retrieving batch status: {str(e)}")
            raise

    def get_data_quality_metrics(self, batch_id=None, limit=10):
        """Get data quality metrics"""
        try:
            if batch_id:
                self.cursor.execute("""
                    SELECT m.batch_id, b.source_system, m.metric_name, 
                           m.metric_value, m.measurement_time
                    FROM data_quality_metrics m
                    JOIN batch_transactions b ON m.batch_id = b.batch_id
                    WHERE m.batch_id = %s
                    ORDER BY m.measurement_time DESC;
                """, (batch_id,))
            else:
                self.cursor.execute("""
                    SELECT m.batch_id, b.source_system, m.metric_name, 
                           m.metric_value, m.measurement_time
                    FROM data_quality_metrics m
                    JOIN batch_transactions b ON m.batch_id = b.batch_id
                    ORDER BY m.measurement_time DESC
                    LIMIT %s;
                """, (limit,))
            
            columns = ['batch_id', 'source_system', 'metric_name', 
                      'metric_value', 'measurement_time']
            return [dict(zip(columns, row)) for row in self.cursor.fetchall()]
        except Exception as e:
            print(f"Error retrieving data quality metrics: {str(e)}")
            raise

    def get_data_lineage(self, batch_id=None, limit=10):
        """Get data lineage information"""
        try:
            if batch_id:
                self.cursor.execute("""
                    SELECT l.batch_id, b.source_system, l.source_table, 
                           l.target_table, l.transformation_type, 
                           l.transformation_time
                    FROM data_lineage l
                    JOIN batch_transactions b ON l.batch_id = b.batch_id
                    WHERE l.batch_id = %s
                    ORDER BY l.transformation_time DESC;
                """, (batch_id,))
            else:
                self.cursor.execute("""
                    SELECT l.batch_id, b.source_system, l.source_table, 
                           l.target_table, l.transformation_type, 
                           l.transformation_time
                    FROM data_lineage l
                    JOIN batch_transactions b ON l.batch_id = b.batch_id
                    ORDER BY l.transformation_time DESC
                    LIMIT %s;
                """, (limit,))
            
            columns = ['batch_id', 'source_system', 'source_table', 'target_table',
                      'transformation_type', 'transformation_time']
            return [dict(zip(columns, row)) for row in self.cursor.fetchall()]
        except Exception as e:
            print(f"Error retrieving data lineage: {str(e)}")
            raise

    def __del__(self):
        """Cleanup database connections"""
        try:
            if hasattr(self, 'cursor') and self.cursor:
                self.cursor.close()
            if hasattr(self, 'conn') and self.conn:
                self.conn.close()
        except:
            pass # Ignore cleanup errors

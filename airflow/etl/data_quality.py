"""
Data quality checks for the financial data warehouse
"""
from typing import Dict, List, Any
import psycopg2
from datetime import datetime, timedelta
import logging
import os

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('data_quality')

def get_warehouse_conn():
    """Get data warehouse connection"""
    return psycopg2.connect(
        dbname='financial_warehouse',
        user=os.getenv('POSTGRES_USER'),
        password=os.getenv('POSTGRES_PASSWORD'),
        host='postgres_warehouse',
        port=5432
    )

class DataQualityCheck:
    def __init__(self):
        self.conn = get_warehouse_conn()
        self.results = []
        
    def run_check(self, check_name: str, query: str, expected_result: Any = True) -> bool:
        """Run a data quality check"""
        try:
            cursor = self.conn.cursor()
            cursor.execute(query)
            actual_result = cursor.fetchone()[0]
            
            passed = actual_result == expected_result
            
            self.results.append({
                'check_name': check_name,
                'timestamp': datetime.now(),
                'passed': passed,
                'actual_result': actual_result,
                'expected_result': expected_result
            })
            
            if not passed:
                logger.warning(f"Data quality check failed: {check_name}")
                logger.warning(f"Expected: {expected_result}, Got: {actual_result}")
            
            return passed
            
        except Exception as e:
            logger.error(f"Error running check {check_name}: {str(e)}")
            return False
        finally:
            cursor.close()

    def check_null_values(self) -> bool:
        """Check for unexpected null values in critical columns"""
        checks = [
            ("fact_transactions.amount_null", """
                SELECT COUNT(*) = 0 
                FROM fact_transactions 
                WHERE transaction_amount IS NULL 
                OR transaction_amount_usd IS NULL
            """),
            ("fact_transactions.keys_null", """
                SELECT COUNT(*) = 0 
                FROM fact_transactions 
                WHERE time_key IS NULL 
                OR customer_key IS NULL 
                OR transaction_type_key IS NULL 
                OR currency_key IS NULL 
                OR status_key IS NULL
            """),
            ("dim_customer.id_null", """
                SELECT COUNT(*) = 0 
                FROM dim_customer 
                WHERE customer_id IS NULL
            """)
        ]
        
        return all(self.run_check(name, query) for name, query in checks)

    def check_referential_integrity(self) -> bool:
        """Check referential integrity between fact and dimension tables"""
        checks = [
            ("fact_time_integrity", """
                SELECT COUNT(*) = 0 
                FROM fact_transactions f 
                LEFT JOIN dim_time t ON f.time_key = t.time_key 
                WHERE t.time_key IS NULL
            """),
            ("fact_customer_integrity", """
                SELECT COUNT(*) = 0 
                FROM fact_transactions f 
                LEFT JOIN dim_customer c ON f.customer_key = c.customer_key 
                WHERE c.customer_key IS NULL
            """),
            ("fact_currency_integrity", """
                SELECT COUNT(*) = 0 
                FROM fact_transactions f 
                LEFT JOIN dim_currency c ON f.currency_key = c.currency_key 
                WHERE c.currency_key IS NULL
            """)
        ]
        
        return all(self.run_check(name, query) for name, query in checks)

    def check_value_ranges(self) -> bool:
        """Check if values are within expected ranges"""
        checks = [
            ("transaction_amount_positive", """
                SELECT COUNT(*) = 0 
                FROM fact_transactions 
                WHERE transaction_amount <= 0
            """),
            ("date_range_valid", f"""
                SELECT COUNT(*) = 0 
                FROM fact_transactions 
                WHERE transaction_date > CURRENT_TIMESTAMP 
                OR transaction_date < '2020-01-01'
            """),
            ("exchange_rate_valid", """
                SELECT COUNT(*) = 0 
                FROM dim_currency 
                WHERE exchange_rate <= 0
            """)
        ]
        
        return all(self.run_check(name, query) for name, query in checks)

    def check_data_freshness(self) -> bool:
        """Check if data is being updated regularly"""
        checks = [
            ("recent_transactions_exist", f"""
                SELECT COUNT(*) > 0 
                FROM fact_transactions 
                WHERE transaction_date >= CURRENT_TIMESTAMP - INTERVAL '1 day'
            """),
            ("currency_rates_fresh", """
                SELECT COUNT(*) = 0 
                FROM dim_currency 
                WHERE rate_date < CURRENT_DATE - INTERVAL '7 days'
            """)
        ]
        
        return all(self.run_check(name, query) for name, query in checks)

    def check_duplicates(self) -> bool:
        """Check for duplicate records"""
        checks = [
            ("customer_duplicates", """
                SELECT COUNT(*) = 0 
                FROM (
                    SELECT customer_id 
                    FROM dim_customer 
                    GROUP BY customer_id 
                    HAVING COUNT(*) > 1
                ) t
            """),
            ("transaction_duplicates", """
                SELECT COUNT(*) = 0 
                FROM (
                    SELECT transaction_date, customer_key, transaction_amount, currency_key 
                    FROM fact_transactions 
                    GROUP BY transaction_date, customer_key, transaction_amount, currency_key 
                    HAVING COUNT(*) > 1
                ) t
            """)
        ]
        
        return all(self.run_check(name, query) for name, query in checks)

    def store_check_results(self):
        """Store data quality check results in the warehouse"""
        try:
            cursor = self.conn.cursor()
            
            # Create results table if it doesn't exist
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS data_quality_results (
                    check_id SERIAL PRIMARY KEY,
                    check_name VARCHAR(100) NOT NULL,
                    check_timestamp TIMESTAMP NOT NULL,
                    passed BOOLEAN NOT NULL,
                    actual_result VARCHAR(1000),
                    expected_result VARCHAR(1000),
                    created_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            # Store results
            for result in self.results:
                cursor.execute("""
                    INSERT INTO data_quality_results 
                    (check_name, check_timestamp, passed, actual_result, expected_result)
                    VALUES (%s, %s, %s, %s, %s)
                """, (
                    result['check_name'],
                    result['timestamp'],
                    result['passed'],
                    str(result['actual_result']),
                    str(result['expected_result'])
                ))
            
            self.conn.commit()
            
        except Exception as e:
            logger.error(f"Error storing check results: {str(e)}")
            self.conn.rollback()
        finally:
            cursor.close()

    def run_all_checks(self) -> bool:
        """Run all data quality checks"""
        logger.info("Starting data quality checks...")
        
        checks = [
            self.check_null_values(),
            self.check_referential_integrity(),
            self.check_value_ranges(),
            self.check_data_freshness(),
            self.check_duplicates()
        ]
        
        self.store_check_results()
        
        all_passed = all(checks)
        logger.info(f"Data quality checks completed. All passed: {all_passed}")
        
        return all_passed

    def __del__(self):
        """Close connection when object is destroyed"""
        if hasattr(self, 'conn'):
            self.conn.close()

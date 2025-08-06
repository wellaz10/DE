import pymongo
import psycopg2
import time
from datetime import datetime

def test_mongodb_connection():
    """Test connection to MongoDB"""
    try:
        client = pymongo.MongoClient(
            "mongodb://financial_user:financial_pass@mongodb:27017/financial"
        )
        db = client.financial
        print("MongoDB Connection: SUCCESS")
        print(f"Collections: {db.list_collection_names()}")
        return True
    except Exception as e:
        print(f"MongoDB Connection: FAILED - {str(e)}")
        return False

def test_postgres_connection():
    """Test connection to source PostgreSQL"""
    try:
        conn = psycopg2.connect(
            dbname="financial",
            user="postgres",
            password="postgres",
            host="postgres",
            port="5432"
        )
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM transactions")
        count = cur.fetchone()[0]
        print("PostgreSQL Connection: SUCCESS")
        print(f"Transaction count: {count}")
        cur.close()
        conn.close()
        return True
    except Exception as e:
        print(f"PostgreSQL Connection: FAILED - {str(e)}")
        return False

def test_warehouse_connection():
    """Test connection to data warehouse"""
    try:
        conn = psycopg2.connect(
            dbname="financial_warehouse",
            user="postgres",
            password="postgres",
            host="postgres_warehouse",
            port="5432"
        )
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM fact_transactions")
        count = cur.fetchone()[0]
        print("Data Warehouse Connection: SUCCESS")
        print(f"Fact table record count: {count}")
        cur.close()
        conn.close()
        return True
    except Exception as e:
        print(f"Data Warehouse Connection: FAILED - {str(e)}")
        return False

def main():
    """Main function to test all connections"""
    print(f"\nTesting database connections at {datetime.now()}")
    print("-" * 50)
    
    mongodb_ok = test_mongodb_connection()
    postgres_ok = test_postgres_connection()
    warehouse_ok = test_warehouse_connection()
    
    print("\nConnection Test Summary:")
    print(f"MongoDB: {'✓' if mongodb_ok else '✗'}")
    print(f"PostgreSQL: {'✓' if postgres_ok else '✗'}")
    print(f"Data Warehouse: {'✓' if warehouse_ok else '✗'}")
    
    if all([mongodb_ok, postgres_ok, warehouse_ok]):
        print("\nAll connections successful! Infrastructure is ready.")
        return 0
    else:
        print("\nSome connections failed. Please check the error messages above.")
        return 1

if __name__ == "__main__":
    # Add initial delay to allow databases to start
    print("Waiting for databases to initialize...")
    time.sleep(10)
    main()

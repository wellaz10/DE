"""
Utility script to view data governance information
"""
from data_governance import DataGovernance
from tabulate import tabulate
import sys

def print_table(data, title):
    """Print data in a nicely formatted table"""
    if not data:
        print(f"\nNo {title} data found.")
        return
        
    print(f"\n{title}:")
    print(tabulate(data, headers="keys", tablefmt="grid"))

def main():
    try:
        governance = DataGovernance()
        
        # Get optional batch_id from command line
        batch_id = int(sys.argv[1]) if len(sys.argv) > 1 else None
        
        # Get and display batch status
        batches = governance.get_batch_status(batch_id)
        print_table(batches, "Batch Processes")
        
        # Get and display data quality metrics
        metrics = governance.get_data_quality_metrics(batch_id)
        print_table(metrics, "Data Quality Metrics")
        
        # Get and display data lineage
        lineage = governance.get_data_lineage(batch_id)
        print_table(lineage, "Data Lineage")
        
    except Exception as e:
        print(f"Error: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()

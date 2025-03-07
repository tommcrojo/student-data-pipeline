"""Data quality checks for the pipeline"""
import logging
import os

logger = logging.getLogger(__name__)

def run_raw_data_checks():
    """Check if raw data files exist and are valid"""
    logger.info("Running data quality checks...")
    
    files = [
        '/opt/airflow/data/raw/official_student_raw.csv',
        '/opt/airflow/data/raw/esi_student_raw.csv',
        '/opt/airflow/data/raw/titp_student_raw.csv'
    ]
    
    for file_path in files:
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Missing required file: {file_path}")
        
        file_size = os.path.getsize(file_path)
        if file_size == 0:
            raise ValueError(f"File is empty: {file_path}")
        
        # Check if file has at least 2 lines (header + data)
        with open(file_path, 'r', encoding='utf-8') as f:
            lines = f.readlines()
            if len(lines) < 2:
                raise ValueError(f"File has no data rows: {file_path}")
            
            # Check for comma delimiter
            if ',' not in lines[0]:
                raise ValueError(f"File doesn't appear to be comma-delimited: {file_path}")
        
        logger.info(f"✓ Validated {os.path.basename(file_path)} ({file_size} bytes, {len(lines)} rows)")
    
    logger.info("All data quality checks passed!")
    return True

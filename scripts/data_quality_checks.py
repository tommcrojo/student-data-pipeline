"""Data quality checks for the pipeline - optimized for parallel execution"""
import logging
import os
from typing import Dict

logger = logging.getLogger(__name__)

def check_single_file(file_path: str, source_name: str) -> bool:
    """
    Check if a single data file exists and is valid
    
    Args:
        file_path: Path to the CSV file
        source_name: Name of the source (for logging)
    
    Returns:
        bool: True if file passes all checks
        
    Raises:
        FileNotFoundError: If file doesn't exist
        ValueError: If file validation fails
    """
    logger.info(f"Checking {source_name} data file...")
    
    # Check file exists
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Missing {source_name} file: {file_path}")
    
    # Check file is not empty
    file_size = os.path.getsize(file_path)
    if file_size == 0:
        raise ValueError(f"{source_name} file is empty: {file_path}")
    
    # Check file has header + at least one data row
    with open(file_path, 'r', encoding='utf-8') as f:
        lines = f.readlines()
        
        if len(lines) < 2:
            raise ValueError(f"{source_name} file has no data rows: {file_path}")
        
        # Check for semicolon delimiter
        if ';' not in lines[0]:
            raise ValueError(f"{source_name} file doesn't appear to be semicolon-delimited: {file_path}")
    
    logger.info(f"✓ {source_name} file validated: {file_size} bytes, {len(lines)} rows")
    return True


def run_raw_data_checks() -> bool:
    """
    Legacy function - check all files sequentially
    Kept for backward compatibility

    Returns:
        bool: True if all checks pass
    """
    logger.info("Running sequential data quality checks...")

    files: Dict[str, str] = {
        '/opt/airflow/data/raw/official_student_raw.csv': 'Official',
        '/opt/airflow/data/raw/esi_student_raw.csv': 'ESI',
        '/opt/airflow/data/raw/titp_student_raw.csv': 'TitP'
    }

    for file_path, source_name in files.items():
        check_single_file(file_path, source_name)

    logger.info("All data quality checks passed!")
    return True

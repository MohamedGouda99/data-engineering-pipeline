"""
Data Extraction Module
Extracts data from various sources (APIs, databases, files)
"""

import pandas as pd
import requests
import psycopg2
from sqlalchemy import create_engine
import logging
from datetime import datetime
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataExtractor:
    """Extract data from various sources"""
    
    def __init__(self, config):
        self.config = config
        self.output_dir = config.get('output_dir', './data/raw')
        os.makedirs(self.output_dir, exist_ok=True)
    
    def extract_from_api(self, api_url, params=None, headers=None):
        """Extract data from REST API"""
        try:
            logger.info(f"Extracting data from API: {api_url}")
            response = requests.get(api_url, params=params, headers=headers)
            response.raise_for_status()
            
            data = response.json()
            df = pd.DataFrame(data)
            
            # Save to file
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            output_file = f"{self.output_dir}/api_data_{timestamp}.csv"
            df.to_csv(output_file, index=False)
            
            logger.info(f"Extracted {len(df)} records to {output_file}")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting from API: {str(e)}")
            raise
    
    def extract_from_database(self, connection_string, query):
        """Extract data from database"""
        try:
            logger.info("Extracting data from database")
            engine = create_engine(connection_string)
            df = pd.read_sql(query, engine)
            
            # Save to file
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            output_file = f"{self.output_dir}/db_data_{timestamp}.csv"
            df.to_csv(output_file, index=False)
            
            logger.info(f"Extracted {len(df)} records to {output_file}")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting from database: {str(e)}")
            raise
    
    def extract_from_file(self, file_path, file_type='csv'):
        """Extract data from file"""
        try:
            logger.info(f"Extracting data from file: {file_path}")
            
            if file_type == 'csv':
                df = pd.read_csv(file_path)
            elif file_type == 'json':
                df = pd.read_json(file_path)
            elif file_type == 'parquet':
                df = pd.read_parquet(file_path)
            else:
                raise ValueError(f"Unsupported file type: {file_type}")
            
            logger.info(f"Extracted {len(df)} records from {file_path}")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting from file: {str(e)}")
            raise

def extract_data():
    """Main extraction function"""
    config = {
        'output_dir': './data/raw',
        'api_url': os.getenv('API_URL', 'https://api.example.com/data'),
        'db_connection': os.getenv('DB_CONNECTION', 'postgresql://user:pass@localhost/db')
    }
    
    extractor = DataExtractor(config)
    
    # Extract from multiple sources
    try:
        # Extract from API
        api_data = extractor.extract_from_api(config['api_url'])
        
        # Extract from database
        db_query = "SELECT * FROM transactions WHERE date >= CURRENT_DATE - INTERVAL '1 day'"
        db_data = extractor.extract_from_database(config['db_connection'], db_query)
        
        logger.info("Data extraction completed successfully")
        return True
        
    except Exception as e:
        logger.error(f"Data extraction failed: {str(e)}")
        return False

if __name__ == "__main__":
    extract_data()


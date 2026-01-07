"""
Data Loading Module
Loads transformed data into data warehouse/lake
"""

import pandas as pd
from sqlalchemy import create_engine
import boto3
from google.cloud import bigquery
import logging
from datetime import datetime
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataLoader:
    """Load data into various destinations"""
    
    def __init__(self, config):
        self.config = config
    
    def load_to_database(self, df, connection_string, table_name, if_exists='append'):
        """Load data to relational database"""
        try:
            logger.info(f"Loading data to database table: {table_name}")
            engine = create_engine(connection_string)
            
            df.to_sql(
                table_name,
                engine,
                if_exists=if_exists,
                index=False,
                method='multi',
                chunksize=1000
            )
            
            logger.info(f"Successfully loaded {len(df)} records to {table_name}")
            return True
            
        except Exception as e:
            logger.error(f"Error loading to database: {str(e)}")
            raise
    
    def load_to_s3(self, df, bucket_name, key, file_format='parquet'):
        """Load data to S3"""
        try:
            logger.info(f"Loading data to S3: s3://{bucket_name}/{key}")
            s3_client = boto3.client('s3')
            
            if file_format == 'parquet':
                buffer = df.to_parquet(index=False)
            elif file_format == 'csv':
                buffer = df.to_csv(index=False).encode('utf-8')
            else:
                raise ValueError(f"Unsupported format: {file_format}")
            
            s3_client.put_object(
                Bucket=bucket_name,
                Key=key,
                Body=buffer
            )
            
            logger.info(f"Successfully loaded data to S3")
            return True
            
        except Exception as e:
            logger.error(f"Error loading to S3: {str(e)}")
            raise
    
    def load_to_bigquery(self, df, project_id, dataset_id, table_name):
        """Load data to Google BigQuery"""
        try:
            logger.info(f"Loading data to BigQuery: {project_id}.{dataset_id}.{table_name}")
            
            client = bigquery.Client(project=project_id)
            table_ref = client.dataset(dataset_id).table(table_name)
            
            job_config = bigquery.LoadJobConfig(
                write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                autodetect=True
            )
            
            job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
            job.result()  # Wait for job to complete
            
            logger.info(f"Successfully loaded {len(df)} records to BigQuery")
            return True
            
        except Exception as e:
            logger.error(f"Error loading to BigQuery: {str(e)}")
            raise
    
    def load_to_snowflake(self, df, connection_params, table_name):
        """Load data to Snowflake"""
        try:
            logger.info(f"Loading data to Snowflake table: {table_name}")
            
            from snowflake.connector import connect
            from snowflake.connector.pandas_tools import write_pandas
            
            conn = connect(**connection_params)
            
            success, nchunks, nrows, _ = write_pandas(
                conn,
                df,
                table_name.upper(),
                auto_create_table=True
            )
            
            if success:
                logger.info(f"Successfully loaded {nrows} records to Snowflake")
                return True
            else:
                raise Exception("Failed to load data to Snowflake")
                
        except Exception as e:
            logger.error(f"Error loading to Snowflake: {str(e)}")
            raise

def load_data():
    """Main loading function"""
    config = {
        'input_dir': './data/transformed',
        'db_connection': os.getenv('DB_CONNECTION', 'postgresql://user:pass@localhost/dw'),
        's3_bucket': os.getenv('S3_BUCKET', 'data-lake-bucket'),
        'bigquery_project': os.getenv('BIGQUERY_PROJECT', 'my-project'),
        'bigquery_dataset': os.getenv('BIGQUERY_DATASET', 'analytics')
    }
    
    loader = DataLoader(config)
    
    # Find all transformed data files
    input_dir = config['input_dir']
    if os.path.exists(input_dir):
        files = [f for f in os.listdir(input_dir) if f.endswith('.csv')]
        
        for file in files:
            input_file = os.path.join(input_dir, file)
            try:
                df = pd.read_csv(input_file)
                
                # Load to multiple destinations
                # 1. Data Warehouse (PostgreSQL)
                loader.load_to_database(
                    df,
                    config['db_connection'],
                    'transformed_data'
                )
                
                # 2. Data Lake (S3)
                timestamp = datetime.now().strftime('%Y%m%d')
                s3_key = f"transformed/{timestamp}/{file}"
                loader.load_to_s3(df, config['s3_bucket'], s3_key)
                
                logger.info(f"Successfully loaded {file}")
                
            except Exception as e:
                logger.error(f"Failed to load {file}: {str(e)}")
    
    logger.info("Data loading completed")

if __name__ == "__main__":
    load_data()


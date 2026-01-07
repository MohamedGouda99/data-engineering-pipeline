"""
Data Transformation Module
Transforms and cleans extracted data
"""

import pandas as pd
import numpy as np
import logging
from datetime import datetime
import os
import re

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataTransformer:
    """Transform and clean data"""
    
    def __init__(self, config):
        self.config = config
        self.output_dir = config.get('output_dir', './data/transformed')
        os.makedirs(self.output_dir, exist_ok=True)
    
    def clean_data(self, df):
        """Clean and standardize data"""
        logger.info("Cleaning data...")
        
        # Remove duplicates
        df = df.drop_duplicates()
        
        # Handle missing values
        df = df.fillna({
            'numeric_col': 0,
            'text_col': 'Unknown',
            'date_col': pd.NaT
        })
        
        # Remove outliers (example: for numeric columns)
        numeric_cols = df.select_dtypes(include=[np.number]).columns
        for col in numeric_cols:
            Q1 = df[col].quantile(0.25)
            Q3 = df[col].quantile(0.75)
            IQR = Q3 - Q1
            lower_bound = Q1 - 1.5 * IQR
            upper_bound = Q3 + 1.5 * IQR
            df = df[(df[col] >= lower_bound) & (df[col] <= upper_bound)]
        
        logger.info(f"Data cleaned. Remaining records: {len(df)}")
        return df
    
    def standardize_format(self, df):
        """Standardize data formats"""
        logger.info("Standardizing data formats...")
        
        # Standardize date formats
        date_columns = df.select_dtypes(include=['object']).columns
        for col in date_columns:
            if 'date' in col.lower() or 'time' in col.lower():
                try:
                    df[col] = pd.to_datetime(df[col], errors='coerce')
                except:
                    pass
        
        # Standardize text (uppercase, trim)
        text_columns = df.select_dtypes(include=['object']).columns
        for col in text_columns:
            if df[col].dtype == 'object':
                df[col] = df[col].astype(str).str.strip().str.upper()
        
        return df
    
    def enrich_data(self, df):
        """Enrich data with additional fields"""
        logger.info("Enriching data...")
        
        # Add timestamp
        df['processed_at'] = datetime.now()
        
        # Add derived fields (examples)
        if 'amount' in df.columns and 'quantity' in df.columns:
            df['total_value'] = df['amount'] * df['quantity']
        
        if 'date' in df.columns:
            df['year'] = pd.to_datetime(df['date']).dt.year
            df['month'] = pd.to_datetime(df['date']).dt.month
            df['day_of_week'] = pd.to_datetime(df['date']).dt.day_name()
        
        return df
    
    def aggregate_data(self, df, group_by, agg_dict):
        """Aggregate data"""
        logger.info(f"Aggregating data by {group_by}...")
        aggregated = df.groupby(group_by).agg(agg_dict).reset_index()
        return aggregated
    
    def transform(self, input_file, output_file=None):
        """Main transformation function"""
        try:
            logger.info(f"Transforming data from {input_file}")
            
            # Load data
            df = pd.read_csv(input_file)
            logger.info(f"Loaded {len(df)} records")
            
            # Apply transformations
            df = self.clean_data(df)
            df = self.standardize_format(df)
            df = self.enrich_data(df)
            
            # Save transformed data
            if output_file is None:
                timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
                output_file = f"{self.output_dir}/transformed_data_{timestamp}.csv"
            
            df.to_csv(output_file, index=False)
            logger.info(f"Transformed data saved to {output_file}")
            
            return df
            
        except Exception as e:
            logger.error(f"Error transforming data: {str(e)}")
            raise

def transform_data():
    """Main transformation function"""
    config = {
        'input_dir': './data/raw',
        'output_dir': './data/transformed'
    }
    
    transformer = DataTransformer(config)
    
    # Find all raw data files
    input_dir = config['input_dir']
    if os.path.exists(input_dir):
        files = [f for f in os.listdir(input_dir) if f.endswith('.csv')]
        
        for file in files:
            input_file = os.path.join(input_dir, file)
            try:
                transformer.transform(input_file)
            except Exception as e:
                logger.error(f"Failed to transform {file}: {str(e)}")
    
    logger.info("Data transformation completed")

if __name__ == "__main__":
    transform_data()


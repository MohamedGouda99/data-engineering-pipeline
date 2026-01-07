"""
Apache Spark Data Processing Job
Process large-scale data using Spark
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, sum, avg, max, min
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session(app_name="DataProcessing"):
    """Create Spark session"""
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    return spark

def process_data(spark, input_path, output_path):
    """Process data using Spark"""
    try:
        logger.info(f"Reading data from {input_path}")
        
        # Read data
        df = spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .csv(input_path)
        
        logger.info(f"Loaded {df.count()} records")
        
        # Data transformations
        logger.info("Applying transformations...")
        
        # Clean data
        df_cleaned = df.filter(col("user_id").isNotNull())
        
        # Add derived columns
        df_transformed = df_cleaned.withColumn(
            "category",
            when(col("amount") < 100, "small")
            .when(col("amount") < 1000, "medium")
            .otherwise("large")
        )
        
        # Aggregate data
        logger.info("Aggregating data...")
        df_aggregated = df_transformed.groupBy("category", "date") \
            .agg(
                count("*").alias("transaction_count"),
                sum("amount").alias("total_amount"),
                avg("amount").alias("avg_amount"),
                max("amount").alias("max_amount"),
                min("amount").alias("min_amount")
            )
        
        # Write output
        logger.info(f"Writing results to {output_path}")
        df_aggregated.write \
            .mode("overwrite") \
            .option("header", "true") \
            .csv(output_path)
        
        logger.info("Data processing completed successfully")
        return True
        
    except Exception as e:
        logger.error(f"Error processing data: {str(e)}")
        raise

def main():
    """Main function"""
    spark = create_spark_session("DataProcessingJob")
    
    try:
        input_path = "s3://data-lake/raw/transactions/"
        output_path = "s3://data-lake/processed/aggregated/"
        
        process_data(spark, input_path, output_path)
        
    finally:
        spark.stop()

if __name__ == "__main__":
    main()


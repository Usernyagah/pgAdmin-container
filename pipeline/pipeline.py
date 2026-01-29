import os
import psycopg2
import json
import time
import logging
import schedule
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/app/logs/pipeline.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class DataPipeline:
    def __init__(self):
        self.db_url = os.getenv('DATABASE_URL', 'postgresql://postgres:postgres@postgres:5432/datapipeline')
        self.connection = None
        
    def connect_to_db(self):
        """Connect to PostgreSQL database"""
        try:
            self.connection = psycopg2.connect(self.db_url)
            logger.info("Connected to database successfully")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to database: {e}")
            return False
    
    def fetch_unprocessed_data(self):
        """Fetch raw data that hasn't been processed"""
        try:
            cursor = self.connection.cursor()
            query = """
                SELECT id, source, data, timestamp 
                FROM raw_data 
                WHERE processed = FALSE 
                ORDER BY timestamp ASC
                LIMIT 10
            """
            cursor.execute(query)
            results = cursor.fetchall()
            cursor.close()
            return results
        except Exception as e:
            logger.error(f"Error fetching unprocessed data: {e}")
            return []
    
    def process_data(self, raw_data):
        """Process raw data and return processed result"""
        processed_results = []
        
        for row in raw_data:
            id, source, data, timestamp = row
            
            try:
                # Example processing logic
                processed_result = {
                    'source': source,
                    'original_timestamp': timestamp.isoformat(),
                    'processed_timestamp': datetime.now().isoformat(),
                    'data_type': self.detect_data_type(data),
                    'record_count': 1,
                    'validation_status': 'valid'
                }
                
                # Add specific processing based on source
                if source == 'api_source':
                    processed_result['api_processed'] = True
                elif source == 'file_source':
                    processed_result['file_processed'] = True
                elif source == 'stream_source':
                    processed_result['stream_processed'] = True
                
                processed_results.append((id, processed_result))
                
            except Exception as e:
                logger.error(f"Error processing record {id}: {e}")
                continue
        
        return processed_results
    
    def detect_data_type(self, data):
        """Detect the type of data"""
        if isinstance(data, dict):
            if 'user_id' in data:
                return 'user_activity'
            elif 'transaction_id' in data:
                return 'financial_transaction'
            elif 'sensor_id' in data:
                return 'sensor_reading'
        return 'unknown'
    
    def save_processed_data(self, processed_results):
        """Save processed data to the database"""
        try:
            cursor = self.connection.cursor()
            
            for raw_id, result in processed_results:
                # Insert processed data
                insert_query = """
                    INSERT INTO processed_data (raw_data_id, result, status)
                    VALUES (%s, %s, 'completed')
                """
                cursor.execute(insert_query, (raw_id, json.dumps(result)))
                
                # Mark raw data as processed
                update_query = """
                    UPDATE raw_data 
                    SET processed = TRUE 
                    WHERE id = %s
                """
                cursor.execute(update_query, (raw_id,))
            
            self.connection.commit()
            cursor.close()
            logger.info(f"Saved {len(processed_results)} processed records")
            
        except Exception as e:
            logger.error(f"Error saving processed data: {e}")
            self.connection.rollback()
    
    def log_pipeline_run(self, level, message, metadata=None):
        """Log pipeline activity"""
        try:
            cursor = self.connection.cursor()
            log_query = """
                INSERT INTO pipeline_logs (level, message, metadata)
                VALUES (%s, %s, %s)
            """
            cursor.execute(log_query, (level, message, json.dumps(metadata) if metadata else None))
            self.connection.commit()
            cursor.close()
        except Exception as e:
            logger.error(f"Error logging pipeline activity: {e}")
    
    def run_pipeline(self):
        """Main pipeline execution"""
        logger.info("Starting data pipeline run")
        
        if not self.connect_to_db():
            return
        
        try:
            # Fetch unprocessed data
            raw_data = self.fetch_unprocessed_data()
            
            if not raw_data:
                logger.info("No unprocessed data found")
                self.log_pipeline_run('INFO', 'Pipeline run completed - no data to process')
                return
            
            logger.info(f"Found {len(raw_data)} records to process")
            
            # Process the data
            processed_results = self.process_data(raw_data)
            
            # Save processed data
            self.save_processed_data(processed_results)
            
            # Log successful run
            self.log_pipeline_run(
                'INFO', 
                f'Pipeline processed {len(processed_results)} records',
                {'records_processed': len(processed_results)}
            )
            
            logger.info("Pipeline run completed successfully")
            
        except Exception as e:
            logger.error(f"Pipeline run failed: {e}")
            self.log_pipeline_run('ERROR', f'Pipeline run failed: {str(e)}')
        
        finally:
            if self.connection:
                self.connection.close()

def main():
    pipeline = DataPipeline()
    
    # Run pipeline immediately on start
    pipeline.run_pipeline()
    
    # Schedule pipeline to run every minute (adjust as needed)
    interval = int(os.getenv('PIPELINE_INTERVAL', 60))
    schedule.every(interval).seconds.do(pipeline.run_pipeline)
    
    logger.info(f"Data pipeline scheduled to run every {interval} seconds")
    
    # Keep the script running
    while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == "__main__":
    main()

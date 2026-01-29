import os
import psycopg2
import requests
import pandas as pd
import yaml
import time
import logging
import schedule
from datetime import datetime
from dotenv import load_dotenv
import uuid

# Load environment variables
load_dotenv()

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/app/logs/csv_pipeline.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class CSVPipeline:
    def __init__(self):
        self.db_url = os.getenv('DATABASE_URL', 'postgresql://postgres:postgres@postgres:5432/datapipeline')
        self.connection = None
        self.config = self.load_config()
        
    def load_config(self):
        """Load CSV pipeline configuration"""
        try:
            with open('/app/csv_config.yaml', 'r') as file:
                config = yaml.safe_load(file)
            logger.info("Configuration loaded successfully")
            return config
        except Exception as e:
            logger.error(f"Failed to load configuration: {e}")
            return {}
    
    def connect_to_db(self):
        """Connect to PostgreSQL database"""
        try:
            self.connection = psycopg2.connect(self.db_url)
            logger.info("Connected to database successfully")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to database: {e}")
            return False
    
    def download_csv(self, url, source_name):
        """Download CSV file from URL or local file"""
        try:
            logger.info(f"Downloading CSV from {url}")
            
            if url.startswith('file://'):
                # Handle local file
                file_path = url.replace('file://', '')
                with open(file_path, 'rb') as file:
                    csv_content = file.read()
                file_size = len(csv_content)
                logger.info(f"Read {file_size} bytes from local file {file_path}")
            else:
                # Handle remote URL
                response = requests.get(url, timeout=30)
                response.raise_for_status()
                csv_content = response.content
                file_size = len(response.content)
                logger.info(f"Downloaded {file_size} bytes from {url}")
            
            return csv_content, file_size
            
        except Exception as e:
            logger.error(f"Failed to download CSV from {url}: {e}")
            return None, 0
    
    def parse_csv(self, csv_content, delimiter=',', has_header=True):
        """Parse CSV content using pandas"""
        try:
            from io import StringIO
            csv_data = StringIO(csv_content.decode('utf-8'))
            
            if has_header:
                df = pd.read_csv(csv_data, delimiter=delimiter)
            else:
                df = pd.read_csv(csv_data, delimiter=delimiter, header=None)
            
            logger.info(f"Parsed CSV with {len(df)} rows and {len(df.columns)} columns")
            return df
            
        except Exception as e:
            logger.error(f"Failed to parse CSV: {e}")
            return None
    
    def create_csv_import_record(self, source_name, url, file_size):
        """Create a record in csv_imports table"""
        try:
            cursor = self.connection.cursor()
            import_id = str(uuid.uuid4())
            
            query = """
                INSERT INTO csv_imports (id, source_name, file_url, file_size, import_status)
                VALUES (%s, %s, %s, %s, 'downloading')
                RETURNING id
            """
            cursor.execute(query, (import_id, source_name, url, file_size))
            self.connection.commit()
            cursor.close()
            
            return import_id
            
        except Exception as e:
            logger.error(f"Failed to create CSV import record: {e}")
            return None
    
    def update_csv_import_status(self, import_id, status, rows_imported=0, error_message=None, processing_time=None):
        """Update CSV import record status"""
        try:
            cursor = self.connection.cursor()
            
            query = """
                UPDATE csv_imports 
                SET import_status = %s, rows_imported = %s, error_message = %s, processing_time_seconds = %s
                WHERE id = %s
            """
            cursor.execute(query, (status, rows_imported, error_message, processing_time, import_id))
            self.connection.commit()
            cursor.close()
            
        except Exception as e:
            logger.error(f"Failed to update CSV import status: {e}")
    
    def load_to_users_table(self, df, import_id):
        """Load data to users table"""
        try:
            cursor = self.connection.cursor()
            rows_loaded = 0
            
            for _, row in df.iterrows():
                try:
                    # Map CSV columns to database columns
                    name = row.get('name', row.get('Name', row.get('username', '')))
                    email = row.get('email', row.get('Email', ''))
                    age = row.get('age', row.get('Age', None))
                    city = row.get('city', row.get('City', row.get('location', '')))
                    
                    # Insert into users table
                    query = """
                        INSERT INTO users (name, email, age, city, csv_import_id)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (email) DO NOTHING
                    """
                    cursor.execute(query, (name, email, age, city, import_id))
                    rows_loaded += 1
                    
                except Exception as e:
                    logger.warning(f"Failed to load row to users table: {e}")
                    continue
            
            self.connection.commit()
            cursor.close()
            logger.info(f"Loaded {rows_loaded} rows to users table")
            return rows_loaded
            
        except Exception as e:
            logger.error(f"Failed to load data to users table: {e}")
            return 0
    
    def load_to_products_table(self, df, import_id):
        """Load data to products table"""
        try:
            cursor = self.connection.cursor()
            rows_loaded = 0
            
            for _, row in df.iterrows():
                try:
                    # Map CSV columns to database columns
                    product_name = row.get('product_name', row.get('name', row.get('Product', '')))
                    category = row.get('category', row.get('Category', row.get('type', '')))
                    price = row.get('price', row.get('Price', row.get('cost', 0)))
                    stock = row.get('stock_quantity', row.get('stock', row.get('quantity', 0)))
                    
                    # Convert price to float, handle common price formats
                    try:
                        if isinstance(price, str):
                            price = price.replace('$', '').replace(',', '').strip()
                        price = float(price)
                    except:
                        price = 0.0
                    
                    # Insert into products table
                    query = """
                        INSERT INTO products (product_name, category, price, stock_quantity, csv_import_id)
                        VALUES (%s, %s, %s, %s, %s)
                    """
                    cursor.execute(query, (product_name, category, price, stock, import_id))
                    rows_loaded += 1
                    
                except Exception as e:
                    logger.warning(f"Failed to load row to products table: {e}")
                    continue
            
            self.connection.commit()
            cursor.close()
            logger.info(f"Loaded {rows_loaded} rows to products table")
            return rows_loaded
            
        except Exception as e:
            logger.error(f"Failed to load data to products table: {e}")
            return 0
    
    def process_csv_source(self, source_config):
        """Process a single CSV source"""
        source_name = source_config['name']
        url = source_config['url']
        table = source_config['table']
        delimiter = source_config.get('delimiter', ',')
        has_header = source_config.get('has_header', True)
        
        logger.info(f"Processing CSV source: {source_name}")
        start_time = time.time()
        
        # Download CSV
        csv_content, file_size = self.download_csv(url, source_name)
        if csv_content is None:
            return False
        
        # Create import record
        import_id = self.create_csv_import_record(source_name, url, file_size)
        if not import_id:
            return False
        
        try:
            # Update status to parsing
            self.update_csv_import_status(import_id, 'parsing')
            
            # Parse CSV
            df = self.parse_csv(csv_content, delimiter, has_header)
            if df is None or df.empty:
                self.update_csv_import_status(import_id, 'failed', 0, 'CSV parsing failed or empty file')
                return False
            
            # Update status to loading
            self.update_csv_import_status(import_id, 'loading')
            
            # Load to appropriate table
            if table == 'users':
                rows_loaded = self.load_to_users_table(df, import_id)
            elif table == 'products':
                rows_loaded = self.load_to_products_table(df, import_id)
            else:
                logger.error(f"Unknown target table: {table}")
                self.update_csv_import_status(import_id, 'failed', 0, f'Unknown target table: {table}')
                return False
            
            # Calculate processing time
            processing_time = time.time() - start_time
            
            # Update status to completed
            self.update_csv_import_status(import_id, 'completed', rows_loaded, None, processing_time)
            
            logger.info(f"Successfully processed {source_name}: {rows_loaded} rows loaded in {processing_time:.2f}s")
            return True
            
        except Exception as e:
            processing_time = time.time() - start_time
            error_message = str(e)
            self.update_csv_import_status(import_id, 'failed', 0, error_message, processing_time)
            logger.error(f"Failed to process {source_name}: {e}")
            return False
    
    def run_pipeline(self):
        """Main pipeline execution"""
        logger.info("Starting CSV pipeline run")
        
        if not self.connect_to_db():
            return
        
        try:
            csv_sources = self.config.get('csv_sources', [])
            
            if not csv_sources:
                logger.info("No CSV sources configured")
                return
            
            for source in csv_sources:
                self.process_csv_source(source)
            
            logger.info("CSV pipeline run completed")
            
        except Exception as e:
            logger.error(f"CSV pipeline run failed: {e}")
        
        finally:
            if self.connection:
                self.connection.close()
    
    def log_pipeline_run(self, level, message, metadata=None):
        """Log pipeline activity to database"""
        try:
            cursor = self.connection.cursor()
            log_query = """
                INSERT INTO pipeline_logs (level, message, metadata)
                VALUES (%s, %s, %s)
            """
            cursor.execute(log_query, (level, message, yaml.dump(metadata) if metadata else None))
            self.connection.commit()
            cursor.close()
        except Exception as e:
            logger.error(f"Error logging pipeline activity: {e}")

def main():
    pipeline = CSVPipeline()
    
    # Run pipeline immediately on start
    pipeline.run_pipeline()
    
    # Schedule pipeline to run every 30 seconds for testing
    schedule.every(30).seconds.do(pipeline.run_pipeline)
    
    logger.info("CSV pipeline scheduled to run every 30 seconds")
    
    # Keep the script running
    while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == "__main__":
    main()

-- Initialize database for data pipeline
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Create sample tables
CREATE TABLE IF NOT EXISTS raw_data (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    source VARCHAR(100) NOT NULL,
    data JSONB NOT NULL,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processed BOOLEAN DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS processed_data (
    id UUID PRIMARY KEY DEFAULT uuid4(),
    raw_data_id UUID REFERENCES raw_data(id),
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    result JSONB NOT NULL,
    status VARCHAR(50) DEFAULT 'completed'
);

CREATE TABLE IF NOT EXISTS pipeline_logs (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    level VARCHAR(20) NOT NULL,
    message TEXT NOT NULL,
    metadata JSONB
);

-- CSV Import tables
CREATE TABLE IF NOT EXISTS csv_imports (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    source_name VARCHAR(100) NOT NULL,
    file_url TEXT NOT NULL,
    file_size INTEGER,
    rows_imported INTEGER DEFAULT 0,
    import_status VARCHAR(20) DEFAULT 'pending',
    import_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    error_message TEXT,
    processing_time_seconds FLOAT
);

CREATE TABLE IF NOT EXISTS users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    email VARCHAR(255) UNIQUE,
    age INTEGER,
    city VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    csv_import_id UUID REFERENCES csv_imports(id)
);

CREATE TABLE IF NOT EXISTS products (
    id SERIAL PRIMARY KEY,
    product_name VARCHAR(255) NOT NULL,
    category VARCHAR(100),
    price DECIMAL(10,2),
    stock_quantity INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    csv_import_id UUID REFERENCES csv_imports(id)
);

-- Insert sample data
INSERT INTO raw_data (source, data) VALUES
('api_source', '{"user_id": 1, "action": "login", "timestamp": "2024-01-15T10:00:00Z"}'),
('file_source', '{"transaction_id": "tx123", "amount": 100.50, "currency": "USD"}'),
('stream_source', '{"sensor_id": "temp001", "value": 23.5, "unit": "celsius"}');

-- Create indexes for better performance
CREATE INDEX IF NOT EXISTS idx_raw_data_timestamp ON raw_data(timestamp);
CREATE INDEX IF NOT EXISTS idx_raw_data_processed ON raw_data(processed);
CREATE INDEX IF NOT EXISTS idx_processed_data_timestamp ON processed_data(processed_at);
CREATE INDEX IF NOT EXISTS idx_csv_imports_source ON csv_imports(source_name);
CREATE INDEX IF NOT EXISTS idx_csv_imports_status ON csv_imports(import_status);
CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);
CREATE INDEX IF NOT EXISTS idx_products_category ON products(category);

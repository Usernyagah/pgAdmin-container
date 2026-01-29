# Complete Data Pipeline with Docker

This setup provides a complete data pipeline with PostgreSQL, pgAdmin, and an automated data processing service.

## Architecture

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   pgAdmin   │    │ PostgreSQL  │    │ Data Pipeline│
│   (5050)    │◄──►│   (5432)    │◄──►│  Service    │
└─────────────┘    └─────────────┘    └─────────────┘
```

## Quick Start

1. **Start all services:**
   ```bash
   sudo docker-compose up -d
   ```

2. **Access services:**
   - **pgAdmin**: http://localhost:5050
     - Email: admin@example.com
     - Password: admin123
   - **PostgreSQL**: localhost:5433
     - Username: postgres
     - Password: postgres
     - Database: datapipeline

## Services

### 1. PostgreSQL Database
- **Port**: 5433
- **Database**: `datapipeline`
- **Auto-initializes** with sample data and tables
- **Tables**:
  - `raw_data`: Incoming data from various sources
  - `processed_data`: Processed results
  - `pipeline_logs`: Pipeline execution logs

### 2. pgAdmin
- **Port**: 5050
- **Web interface** for database management
- **Connect to PostgreSQL**:
  - Host: `postgres`
  - Port: 5432
  - Username: `postgres`
  - Password: `postgres`

### 3. Data Pipeline Service
- **Language**: Python
- **Purpose**: Automatically processes raw data
- **Runs every**: 60 seconds (configurable)
- **Features**:
  - Fetches unprocessed data
  - Processes and transforms data
  - Saves results to processed_data table
  - Logs all activities

## How It Works

### Data Flow
1. **Raw data** enters the `raw_data` table
2. **Pipeline service** runs every 60 seconds
3. **Processes** unprocessed records
4. **Saves results** to `processed_data` table
5. **Updates** raw records as processed

### Adding Your Own Data

#### Method 1: Using pgAdmin
1. Open pgAdmin at http://localhost:5050
2. Connect to the database
3. Go to `raw_data` table
4. Right-click → "View/Edit Data" → "All Rows"
5. Add new records with your JSON data

#### Method 2: Using SQL
```sql
INSERT INTO raw_data (source, data) VALUES
('your_source', '{"your": "json", "data": "here"}');
```

#### Method 3: Programmatic
Connect to the database and insert data into the `raw_data` table.

## Monitoring

### Check Pipeline Status
```bash
# View pipeline logs
sudo docker logs data_pipeline

# View database logs
sudo docker logs postgres

# View all running containers
sudo docker ps
```

### Monitor in pgAdmin
1. Open pgAdmin
2. Go to `pipeline_logs` table
3. View recent pipeline activities

## Configuration

### Environment Variables
- `PIPELINE_INTERVAL`: Seconds between pipeline runs (default: 60)
- `DATABASE_URL`: PostgreSQL connection string

### Customizing the Pipeline
Edit `pipeline/pipeline.py` to:
- Change processing logic
- Add new data sources
- Modify data transformation rules
- Adjust scheduling frequency

## Commands

- **Start all**: `sudo docker-compose up -d`
- **Stop all**: `sudo docker-compose down`
- **View logs**: `sudo docker-compose logs -f [service_name]`
- **Rebuild pipeline**: `sudo docker-compose up -d --build data_pipeline`
- **Access pipeline container**: `sudo docker-compose exec data_pipeline bash`

## Data Schema

### raw_data table
- `id`: UUID (primary key)
- `source`: Data source name
- `data`: JSONB data payload
- `timestamp`: When data was received
- `processed`: Boolean flag

### processed_data table
- `id`: UUID (primary key)
- `raw_data_id`: Reference to original data
- `result`: JSONB processed result
- `status`: Processing status

### pipeline_logs table
- `id`: UUID (primary key)
- `timestamp`: Log timestamp
- `level`: Log level (INFO, ERROR, etc.)
- `message`: Log message
- `metadata`: Additional JSON data

## Troubleshooting

### Common Issues
1. **Connection refused**: Ensure all containers are running
2. **Permission denied**: Use sudo with docker commands
3. **Pipeline not processing**: Check logs for errors

### Reset Everything
```bash
sudo docker-compose down -v
sudo docker-compose up -d
```

This will remove all data and start fresh.

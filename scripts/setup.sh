#!/bin/bash

set -e

echo "🚀 Setting up Data Engineering Pipeline..."

# Check prerequisites
if ! command -v python3 &> /dev/null; then
    echo "❌ Python 3 is not installed. Please install it first."
    exit 1
fi

if ! command -v docker &> /dev/null; then
    echo "❌ Docker is not installed. Please install it first."
    exit 1
fi

# Create virtual environment
echo "📦 Creating Python virtual environment..."
python3 -m venv venv
source venv/bin/activate

# Install dependencies
echo "📦 Installing Python dependencies..."
pip install --upgrade pip
pip install -r requirements.txt

# Create necessary directories
echo "📁 Creating project directories..."
mkdir -p data/raw
mkdir -p data/transformed
mkdir -p data/processed
mkdir -p logs
mkdir -p notebooks

# Initialize Airflow
echo "📦 Initializing Airflow..."
export AIRFLOW_HOME=$(pwd)/pipelines/airflow
airflow db init

# Create Airflow user
echo "👤 Creating Airflow admin user..."
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin

# Start services with Docker Compose
echo "🐳 Starting services with Docker Compose..."
docker-compose up -d

# Wait for services to be ready
echo "⏳ Waiting for services to be ready..."
sleep 30

# Check service status
echo "📊 Checking service status..."
docker-compose ps

echo "✅ Setup complete!"
echo ""
echo "📋 Access Information:"
echo "   Airflow UI:    http://localhost:8080 (admin/admin)"
echo "   Jupyter:       http://localhost:8888"
echo "   Kafka:         localhost:9092"
echo ""
echo "📚 Next Steps:"
echo "   1. Access Airflow UI and trigger DAGs"
echo "   2. Configure data sources in .env file"
echo "   3. Set up cloud credentials (AWS, GCP, etc.)"


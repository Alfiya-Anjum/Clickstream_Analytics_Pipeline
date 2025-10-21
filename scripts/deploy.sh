#!/bin/bash

# Clickstream Analytics Pipeline Deployment Script
# Unix/Linux deployment script

set -e  # Exit on any error

echo "🚀 Starting Clickstream Analytics Pipeline Deployment..."

# Configuration
PROJECT_NAME="clickstream-analytics"
DOCKER_IMAGE_TAG="latest"
DOCKER_REGISTRY="your-registry.com"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Logging function
log() {
    echo -e "${GREEN}[$(date +'%Y-%m-%d %H:%M:%S')] $1${NC}"
}

error() {
    echo -e "${RED}[ERROR] $1${NC}"
    exit 1
}

warn() {
    echo -e "${YELLOW}[WARNING] $1${NC}"
}

# Check prerequisites
check_prerequisites() {
    log "Checking prerequisites..."
    
    # Check if Docker is installed
    if ! command -v docker &> /dev/null; then
        error "Docker is not installed. Please install Docker first."
    fi
    
    # Check if Docker Compose is installed
    if ! command -v docker-compose &> /dev/null; then
        error "Docker Compose is not installed. Please install Docker Compose first."
    fi
    
    # Check if Python 3.8+ is available
    if ! command -v python3 &> /dev/null; then
        error "Python 3 is not installed. Please install Python 3.8 or higher."
    fi
    
    # Check Python version
    python_version=$(python3 -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')")
    log "Python version: $python_version"
    
    log "✅ Prerequisites check passed"
}

# Setup environment
setup_environment() {
    log "Setting up environment..."
    
    # Create logs directory
    mkdir -p logs
    mkdir -p examples
    
    # Copy environment template if .env doesn't exist
    if [ ! -f .env ]; then
        if [ -f config/env_example.txt ]; then
            cp config/env_example.txt .env
            warn ".env file created from template. Please update with your actual values."
        else
            error "Environment template not found at config/env_example.txt"
        fi
    fi
    
    # Create necessary directories
    mkdir -p data/kafka data/zookeeper data/postgres
    mkdir -p logs/airflow logs/spark logs/kafka
    
    # Set permissions
    chmod +x scripts/*.sh
    
    log "✅ Environment setup completed"
}

# Install Python dependencies
install_dependencies() {
    log "Installing Python dependencies..."
    
    # Create virtual environment if it doesn't exist
    if [ ! -d "venv" ]; then
        python3 -m venv venv
    fi
    
    # Activate virtual environment
    source venv/bin/activate
    
    # Upgrade pip
    pip install --upgrade pip
    
    # Install requirements
    if [ -f requirements.txt ]; then
        pip install -r requirements.txt
    else
        error "requirements.txt not found"
    fi
    
    log "✅ Dependencies installed"
}

# Build Docker images
build_docker_images() {
    log "Building Docker images..."
    
    # Build main application image
    if [ -f Dockerfile ]; then
        docker build -t ${PROJECT_NAME}:${DOCKER_IMAGE_TAG} .
        log "✅ Docker image built: ${PROJECT_NAME}:${DOCKER_IMAGE_TAG}"
    else
        warn "Dockerfile not found, skipping Docker build"
    fi
    
    # Build additional services if docker-compose.yml exists
    if [ -f docker-compose.yml ]; then
        docker-compose build
        log "✅ Docker Compose services built"
    fi
}

# Start Kafka (if using local Kafka)
start_kafka() {
    log "Starting Kafka services..."
    
    if [ -f docker-compose.yml ]; then
        # Start Kafka and Zookeeper
        docker-compose up -d zookeeper kafka
        
        # Wait for Kafka to be ready
        log "Waiting for Kafka to be ready..."
        timeout=60
        while [ $timeout -gt 0 ]; do
            if docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list &> /dev/null; then
                log "✅ Kafka is ready"
                break
            fi
            sleep 5
            timeout=$((timeout-5))
        done
        
        if [ $timeout -le 0 ]; then
            error "Kafka failed to start within timeout"
        fi
        
        # Create Kafka topics
        docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --create --topic clickstream-events --partitions 3 --replication-factor 1 || true
        
    else
        warn "docker-compose.yml not found, skipping Kafka setup"
    fi
}

# Run tests
run_tests() {
    log "Running tests..."
    
    # Activate virtual environment
    source venv/bin/activate
    
    # Run basic tests
    if [ -f examples/test_pipeline.py ]; then
        python examples/test_pipeline.py
        log "✅ Tests passed"
    else
        warn "test_pipeline.py not found, skipping tests"
    fi
}

# Start Airflow
start_airflow() {
    log "Starting Airflow..."
    
    if [ -f docker-compose.yml ]; then
        # Initialize Airflow database
        docker-compose run --rm airflow-db airflow db init
        
        # Start Airflow services
        docker-compose up -d airflow-db airflow-webserver airflow-scheduler
        
        log "✅ Airflow started"
        log "Airflow UI: http://localhost:8080 (admin/admin)"
    else
        warn "docker-compose.yml not found, skipping Airflow setup"
    fi
}

# Display status
show_status() {
    log "Deployment Status:"
    echo "=================="
    
    # Check Docker containers
    if command -v docker &> /dev/null; then
        echo "Docker containers:"
        docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" | grep -E "(kafka|zookeeper|airflow|postgres)" || echo "No relevant containers running"
    fi
    
    # Check services
    echo ""
    echo "Service endpoints:"
    echo "- Kafka: localhost:9092"
    echo "- Airflow UI: http://localhost:8080"
    echo "- Jupyter: http://localhost:8888 (if enabled)"
    
    echo ""
    echo "Useful commands:"
    echo "- View logs: docker-compose logs -f [service_name]"
    echo "- Stop services: docker-compose down"
    echo "- Generate events: python click_event_generator.py"
    echo "- Run processor: python pyspark_stream_processor.py"
}

# Main deployment flow
main() {
    log "Starting Clickstream Analytics Pipeline deployment..."
    
    check_prerequisites
    setup_environment
    install_dependencies
    build_docker_images
    start_kafka
    run_tests
    start_airflow
    show_status
    
    log "🎉 Deployment completed successfully!"
    log "Next steps:"
    echo "1. Update .env file with your AWS credentials"
    echo "2. Generate events: python click_event_generator.py --duration 60"
    echo "3. Process events: python pyspark_stream_processor.py"
    echo "4. Check Airflow UI for DAG status"
}

# Handle script arguments
case "${1:-deploy}" in
    "deploy")
        main
        ;;
    "test")
        run_tests
        ;;
    "clean")
        log "Cleaning up environment..."
        docker-compose down -v || true
        rm -rf logs/* data/* venv/
        log "Cleanup completed"
        ;;
    "status")
        show_status
        ;;
    *)
        echo "Usage: $0 [deploy|test|clean|status]"
        echo "  deploy: Full deployment (default)"
        echo "  test: Run tests only"
        echo "  clean: Clean up environment"
        echo "  status: Show deployment status"
        exit 1
        ;;
esac

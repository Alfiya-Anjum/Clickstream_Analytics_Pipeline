# Clickstream Analytics Pipeline Deployment Script
# Windows PowerShell deployment script

param(
    [Parameter(Position=0)]
    [ValidateSet("deploy", "test", "clean", "status")]
    [string]$Action = "deploy"
)

# Configuration
$ProjectName = "clickstream-analytics"
$DockerImageTag = "latest"

# Colors for output
$ErrorColor = "Red"
$SuccessColor = "Green"
$WarningColor = "Yellow"

function Write-Log {
    param([string]$Message, [string]$Color = "White")
    $timestamp = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    Write-Host "[$timestamp] $Message" -ForegroundColor $Color
}

function Write-Error-Log {
    param([string]$Message)
    Write-Log "ERROR: $Message" -Color $ErrorColor
    exit 1
}

function Write-Success-Log {
    param([string]$Message)
    Write-Log $Message -Color $SuccessColor
}

function Write-Warning-Log {
    param([string]$Message)
    Write-Log "WARNING: $Message" -Color $WarningColor
}

# Check prerequisites
function Test-Prerequisites {
    Write-Log "Checking prerequisites..."
    
    # Check if Docker is installed
    try {
        $dockerVersion = docker --version
        Write-Log "Docker found: $dockerVersion"
    }
    catch {
        Write-Error-Log "Docker is not installed. Please install Docker Desktop first."
    }
    
    # Check if Docker Compose is available
    try {
        $composeVersion = docker-compose --version
        Write-Log "Docker Compose found: $composeVersion"
    }
    catch {
        Write-Error-Log "Docker Compose is not available. Please ensure Docker Desktop is properly installed."
    }
    
    # Check if Python is installed
    try {
        $pythonVersion = python --version
        Write-Log "Python found: $pythonVersion"
    }
    catch {
        Write-Error-Log "Python is not installed. Please install Python 3.8 or higher."
    }
    
    Write-Success-Log "Prerequisites check passed"
}

# Setup environment
function Initialize-Environment {
    Write-Log "Setting up environment..."
    
    # Create directories
    $directories = @("logs", "examples", "data\kafka", "data\zookeeper", "data\postgres", "logs\airflow", "logs\spark", "logs\kafka")
    
    foreach ($dir in $directories) {
        if (-not (Test-Path $dir)) {
            New-Item -ItemType Directory -Path $dir -Force | Out-Null
            Write-Log "Created directory: $dir"
        }
    }
    
    # Copy environment template if .env doesn't exist
    if (-not (Test-Path ".env")) {
        if (Test-Path "config\env_example.txt") {
            Copy-Item "config\env_example.txt" ".env"
            Write-Warning-Log ".env file created from template. Please update with your actual values."
        }
        else {
            Write-Error-Log "Environment template not found at config\env_example.txt"
        }
    }
    
    Write-Success-Log "Environment setup completed"
}

# Install Python dependencies
function Install-PythonDependencies {
    Write-Log "Installing Python dependencies..."
    
    # Create virtual environment if it doesn't exist
    if (-not (Test-Path "venv")) {
        python -m venv venv
        Write-Log "Created virtual environment"
    }
    
    # Activate virtual environment and install dependencies
    $activateScript = "venv\Scripts\Activate.ps1"
    if (Test-Path $activateScript) {
        & $activateScript
        
        # Upgrade pip
        python -m pip install --upgrade pip
        
        # Install requirements
        if (Test-Path "requirements.txt") {
            pip install -r requirements.txt
        }
        else {
            Write-Error-Log "requirements.txt not found"
        }
    }
    else {
        Write-Error-Log "Failed to activate virtual environment"
    }
    
    Write-Success-Log "Dependencies installed"
}

# Build Docker images
function Build-DockerImages {
    Write-Log "Building Docker images..."
    
    if (Test-Path "Dockerfile") {
        docker build -t "${ProjectName}:${DockerImageTag}" .
        Write-Success-Log "Docker image built: ${ProjectName}:${DockerImageTag}"
    }
    else {
        Write-Warning-Log "Dockerfile not found, skipping Docker build"
    }
    
    if (Test-Path "docker-compose.yml") {
        docker-compose build
        Write-Success-Log "Docker Compose services built"
    }
}

# Start Kafka services
function Start-Kafka {
    Write-Log "Starting Kafka services..."
    
    if (Test-Path "docker-compose.yml") {
        # Start Kafka and Zookeeper
        docker-compose up -d zookeeper kafka
        
        # Wait for Kafka to be ready
        Write-Log "Waiting for Kafka to be ready..."
        $timeout = 60
        while ($timeout -gt 0) {
            try {
                $result = docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list 2>$null
                if ($LASTEXITCODE -eq 0) {
                    Write-Success-Log "Kafka is ready"
                    break
                }
            }
            catch {
                # Continue waiting
            }
            
            Start-Sleep -Seconds 5
            $timeout -= 5
        }
        
        if ($timeout -le 0) {
            Write-Error-Log "Kafka failed to start within timeout"
        }
        
        # Create Kafka topics
        try {
            docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --create --topic clickstream-events --partitions 3 --replication-factor 1
            Write-Log "Created Kafka topic: clickstream-events"
        }
        catch {
            Write-Warning-Log "Failed to create Kafka topic (may already exist)"
        }
    }
    else {
        Write-Warning-Log "docker-compose.yml not found, skipping Kafka setup"
    }
}

# Run tests
function Invoke-Tests {
    Write-Log "Running tests..."
    
    if (Test-Path "examples\test_pipeline.py") {
        # Activate virtual environment and run tests
        $activateScript = "venv\Scripts\Activate.ps1"
        if (Test-Path $activateScript) {
            & $activateScript
            python examples\test_pipeline.py
            Write-Success-Log "Tests passed"
        }
    }
    else {
        Write-Warning-Log "test_pipeline.py not found, skipping tests"
    }
}

# Start Airflow
function Start-Airflow {
    Write-Log "Starting Airflow..."
    
    if (Test-Path "docker-compose.yml") {
        # Initialize Airflow database
        docker-compose run --rm airflow-db airflow db init
        
        # Start Airflow services
        docker-compose up -d airflow-db airflow-webserver airflow-scheduler
        
        Write-Success-Log "Airflow started"
        Write-Log "Airflow UI: http://localhost:8080 (admin/admin)"
    }
    else {
        Write-Warning-Log "docker-compose.yml not found, skipping Airflow setup"
    }
}

# Show deployment status
function Show-Status {
    Write-Log "Deployment Status:"
    Write-Host "=================="
    
    # Check Docker containers
    try {
        Write-Host "Docker containers:"
        docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" | Select-String -Pattern "(kafka|zookeeper|airflow|postgres)"
    }
    catch {
        Write-Warning-Log "Could not retrieve Docker container status"
    }
    
    Write-Host ""
    Write-Host "Service endpoints:"
    Write-Host "- Kafka: localhost:9092"
    Write-Host "- Airflow UI: http://localhost:8080"
    Write-Host "- Jupyter: http://localhost:8888 (if enabled)"
    
    Write-Host ""
    Write-Host "Useful commands:"
    Write-Host "- View logs: docker-compose logs -f [service_name]"
    Write-Host "- Stop services: docker-compose down"
    Write-Host "- Generate events: python click_event_generator.py"
    Write-Host "- Run processor: python pyspark_stream_processor.py"
}

# Clean up environment
function Remove-Environment {
    Write-Log "Cleaning up environment..."
    
    if (Test-Path "docker-compose.yml") {
        docker-compose down -v
    }
    
    if (Test-Path "venv") {
        Remove-Item -Recurse -Force "venv"
    }
    
    Get-ChildItem "logs\*" | Remove-Item -Force
    Get-ChildItem "data\*" | Remove-Item -Force
    
    Write-Success-Log "Cleanup completed"
}

# Main deployment function
function Invoke-MainDeployment {
    Write-Log "Starting Clickstream Analytics Pipeline deployment..."
    
    Test-Prerequisites
    Initialize-Environment
    Install-PythonDependencies
    Build-DockerImages
    Start-Kafka
    Invoke-Tests
    Start-Airflow
    Show-Status
    
    Write-Success-Log "🎉 Deployment completed successfully!"
    Write-Host ""
    Write-Host "Next steps:"
    Write-Host "1. Update .env file with your AWS credentials"
    Write-Host "2. Generate events: python click_event_generator.py --duration 60"
    Write-Host "3. Process events: python pyspark_stream_processor.py"
    Write-Host "4. Check Airflow UI for DAG status"
}

# Main script execution
switch ($Action) {
    "deploy" {
        Invoke-MainDeployment
    }
    "test" {
        Invoke-Tests
    }
    "clean" {
        Remove-Environment
    }
    "status" {
        Show-Status
    }
    default {
        Write-Host "Usage: .\deploy.ps1 [deploy|test|clean|status]"
        Write-Host "  deploy: Full deployment (default)"
        Write-Host "  test: Run tests only"
        Write-Host "  clean: Clean up environment"
        Write-Host "  status: Show deployment status"
        exit 1
    }
}

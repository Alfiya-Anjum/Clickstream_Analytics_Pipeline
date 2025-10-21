#!/usr/bin/env python3
"""
Test script for Clickstream Analytics Pipeline
Demonstrates event generation and processing functionality.
"""

import sys
import os
import json
import time
from datetime import datetime
from pathlib import Path

# Add parent directory to path
sys.path.append(str(Path(__file__).parent.parent))

try:
    from click_event_generator import EventGenerator, ClickstreamEvent
    from setup_logging import setup_logging
    GENERATOR_AVAILABLE = True
except ImportError as e:
    print(f"Warning: Could not import event generator: {e}")
    GENERATOR_AVAILABLE = False

def test_event_generation():
    """Test event generation functionality."""
    print("🧪 Testing Event Generation...")
    
    if not GENERATOR_AVAILABLE:
        print("❌ Event generator not available. Install dependencies first.")
        return False
    
    try:
        # Setup logging
        logger = setup_logging('pipeline_test')
        
        # Create event generator
        generator = EventGenerator(logger)
        
        # Generate sample events
        events = []
        for i in range(10):
            event = generator.generate_event()
            events.append(event)
            
            print(f"Generated event {i+1}: {event.user_id} - {event.event_type} - {event.page_url}")
        
        # Test event serialization
        event_dict = {
            'user_id': events[0].user_id,
            'session_id': events[0].session_id,
            'page_url': events[0].page_url,
            'event_type': events[0].event_type,
            'timestamp': events[0].timestamp,
            'device_type': events[0].device_type,
            'location': events[0].location,
            'browser': events[0].browser
        }
        
        event_json = json.dumps(event_dict, indent=2)
        print(f"\n📄 Sample Event JSON:\n{event_json}")
        
        print("✅ Event generation test passed!")
        return True
        
    except Exception as e:
        print(f"❌ Event generation test failed: {e}")
        return False

def test_configuration():
    """Test configuration loading."""
    print("\n🧪 Testing Configuration Loading...")
    
    try:
        import yaml
        
        # Test AWS config
        if os.path.exists('config/aws_config.yml'):
            with open('config/aws_config.yml', 'r') as f:
                aws_config = yaml.safe_load(f)
            print("✅ AWS configuration loaded successfully")
        else:
            print("⚠️ AWS configuration file not found")
        
        # Test Kafka config
        if os.path.exists('config/kafka_config.yml'):
            with open('config/kafka_config.yml', 'r') as f:
                kafka_config = yaml.safe_load(f)
            print("✅ Kafka configuration loaded successfully")
        else:
            print("⚠️ Kafka configuration file not found")
            
        return True
        
    except Exception as e:
        print(f"❌ Configuration test failed: {e}")
        return False

def test_dependencies():
    """Test required dependencies."""
    print("\n🧪 Testing Dependencies...")
    
    required_packages = [
        'faker',
        'pyyaml',
        'boto3',
        'requests'
    ]
    
    optional_packages = [
        'confluent_kafka',
        'pyspark',
        'psycopg2'
    ]
    
    missing_required = []
    missing_optional = []
    
    for package in required_packages:
        try:
            __import__(package.replace('-', '_'))
            print(f"✅ {package} - Available")
        except ImportError:
            print(f"❌ {package} - Missing (Required)")
            missing_required.append(package)
    
    for package in optional_packages:
        try:
            if package == 'confluent_kafka':
                import confluent_kafka
            elif package == 'pyspark':
                import pyspark
            elif package == 'psycopg2':
                import psycopg2
            print(f"✅ {package} - Available")
        except ImportError:
            print(f"⚠️ {package} - Missing (Optional)")
            missing_optional.append(package)
    
    if missing_required:
        print(f"\n❌ Missing required packages: {missing_required}")
        return False
    
    if missing_optional:
        print(f"\n⚠️ Missing optional packages: {missing_optional}")
    
    return True

def test_directory_structure():
    """Test project directory structure."""
    print("\n🧪 Testing Directory Structure...")
    
    required_dirs = [
        'config',
        'schemas', 
        'airflow_dags',
        'scripts',
        'logs',
        'examples'
    ]
    
    required_files = [
        'click_event_generator.py',
        'pyspark_stream_processor.py',
        'setup_logging.py',
        'requirements.txt',
        'Dockerfile',
        'docker-compose.yml',
        'README.md'
    ]
    
    missing_dirs = []
    missing_files = []
    
    for dir_name in required_dirs:
        if os.path.exists(dir_name):
            print(f"✅ {dir_name}/ - Exists")
        else:
            print(f"❌ {dir_name}/ - Missing")
            missing_dirs.append(dir_name)
    
    for file_name in required_files:
        if os.path.exists(file_name):
            print(f"✅ {file_name} - Exists")
        else:
            print(f"❌ {file_name} - Missing")
            missing_files.append(file_name)
    
    if missing_dirs or missing_files:
        print(f"\n❌ Missing directories: {missing_dirs}")
        print(f"❌ Missing files: {missing_files}")
        return False
    
    return True

def generate_sample_logs():
    """Generate sample log outputs."""
    print("\n📝 Generating Sample Logs...")
    
    sample_logs = [
        "2024-01-15 10:30:15 - clickstream_generator - INFO - Starting event generation with 10 events/second",
        "2024-01-15 10:30:16 - clickstream_generator - INFO - Generated event: user_12345 - page_view - /products/laptops",
        "2024-01-15 10:30:17 - clickstream_generator - INFO - Generated event: user_67890 - add_to_cart - /cart",
        "2024-01-15 10:30:18 - spark_processor - INFO - Processing batch of 50 events",
        "2024-01-15 10:30:19 - spark_processor - INFO - Aggregating page clicks per minute",
        "2024-01-15 10:30:20 - spark_processor - INFO - Writing aggregated data to Redshift",
        "2024-01-15 10:30:21 - airflow_dag - INFO - Clickstream pipeline DAG completed successfully",
        "2024-01-15 10:30:22 - pipeline_test - INFO - All tests passed successfully"
    ]
    
    # Ensure logs directory exists
    os.makedirs('logs', exist_ok=True)
    os.makedirs('examples', exist_ok=True)
    
    # Write sample logs
    with open('examples/sample_logs.txt', 'w') as f:
        for log_line in sample_logs:
            f.write(log_line + '\n')
    
    print("✅ Sample logs written to examples/sample_logs.txt")

def main():
    """Run all tests."""
    print("🚀 Clickstream Analytics Pipeline - Test Suite")
    print("=" * 50)
    
    tests = [
        test_dependencies,
        test_directory_structure,
        test_configuration,
        test_event_generation
    ]
    
    passed = 0
    total = len(tests)
    
    for test in tests:
        try:
            if test():
                passed += 1
        except Exception as e:
            print(f"❌ Test {test.__name__} failed with exception: {e}")
    
    # Generate sample logs regardless of test results
    generate_sample_logs()
    
    print(f"\n📊 Test Results: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 All tests passed! Pipeline is ready to use.")
        return True
    else:
        print("⚠️ Some tests failed. Please check the output above.")
        return False

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)

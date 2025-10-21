#!/usr/bin/env python3
"""
Centralized Logging Setup
Provides consistent logging configuration across all pipeline components.
"""

import logging
import logging.handlers
import os
from datetime import datetime
from pathlib import Path
from typing import Optional

def setup_logging(
    name: str, 
    level: str = "INFO",
    log_dir: str = "logs",
    max_bytes: int = 10 * 1024 * 1024,  # 10MB
    backup_count: int = 5,
    console_output: bool = True
) -> logging.Logger:
    """
    Setup structured logging with both file and console handlers.
    
    Args:
        name: Logger name (usually module name)
        level: Log level (DEBUG, INFO, WARNING, ERROR)
        log_dir: Directory for log files
        max_bytes: Max size for rotating log files
        backup_count: Number of backup files to keep
        console_output: Whether to log to console
    
    Returns:
        Configured logger instance
    """
    
    # Create log directory if it doesn't exist
    log_path = Path(log_dir)
    log_path.mkdir(exist_ok=True)
    
    # Setup logger
    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper()))
    
    # Clear any existing handlers
    logger.handlers.clear()
    
    # Create formatter
    formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    # File handler with rotation
    log_file = log_path / f"{name}_{datetime.now().strftime('%Y%m%d')}.log"
    file_handler = logging.handlers.RotatingFileHandler(
        log_file,
        maxBytes=max_bytes,
        backupCount=backup_count
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    
    # Console handler
    if console_output:
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)
    
    # Prevent duplicate logs
    logger.propagate = False
    
    return logger

class StructuredLogger:
    """Enhanced logger with structured logging capabilities."""
    
    def __init__(self, name: str, level: str = "INFO"):
        self.logger = setup_logging(name, level)
    
    def log_event(self, event_type: str, message: str, **kwargs):
        """Log structured event data."""
        extra_info = " | ".join([f"{k}={v}" for k, v in kwargs.items()])
        full_message = f"{event_type}: {message}"
        if extra_info:
            full_message += f" | {extra_info}"
        self.logger.info(full_message)
    
    def log_performance(self, operation: str, duration: float, **metrics):
        """Log performance metrics."""
        self.log_event(
            "PERFORMANCE", 
            f"{operation} completed in {duration:.3f}s",
            **metrics
        )
    
    def log_error(self, error_msg: str, exception: Optional[Exception] = None, **context):
        """Log errors with context."""
        if exception:
            self.logger.error(f"{error_msg}: {str(exception)}", exc_info=True)
        else:
            self.logger.error(error_msg)
        
        if context:
            context_str = " | ".join([f"{k}={v}" for k, v in context.items()])
            self.logger.error(f"Error context: {context_str}")

# Global logger instances for different components
def get_generator_logger() -> logging.Logger:
    """Get logger for event generator."""
    return setup_logging('clickstream_generator')

def get_processor_logger() -> logging.Logger:
    """Get logger for Spark processor."""
    return setup_logging('spark_processor')

def get_airflow_logger() -> logging.Logger:
    """Get logger for Airflow DAGs."""
    return setup_logging('airflow_dag')

def get_test_logger() -> logging.Logger:
    """Get logger for tests."""
    return setup_logging('pipeline_test')

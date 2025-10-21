#!/usr/bin/env python3
#click_event_generator.py
"""
Clickstream Event Generator
Generates realistic user clickstream events for real-time analytics pipeline.
Supports both Kafka and Kinesis streaming.
"""

import json
import time
import random
import logging
from datetime import datetime, timezone
from typing import Dict, List, Optional
import argparse
from dataclasses import dataclass, asdict

from faker import Faker
import yaml
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Import streaming clients based on configuration
try:
    from confluent_kafka import Producer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    logging.warning("Kafka client not available. Install confluent-kafka.")

try:
    import boto3
    KINESIS_AVAILABLE = True
except ImportError:
    KINESIS_AVAILABLE = False
    logging.warning("AWS Boto3 not available. Install boto3.")

from setup_logging import setup_logging

# Initialize Faker
fake = Faker()

@dataclass
class ClickstreamEvent:
    """Structured clickstream event data model."""
    user_id: str
    session_id: str
    page_url: str
    event_type: str
    timestamp: str
    device_type: str
    location: str
    browser: str
    referrer: str
    duration_seconds: float
    metadata: Dict

class EventGenerator:
    """Generates realistic clickstream events."""
    
    # Realistic page URLs for e-commerce site
    PAGE_URLS = [
        "https://shop.example.com/",
        "https://shop.example.com/products",
        "https://shop.example.com/products/laptops",
        "https://shop.example.com/products/phones",
        "https://shop.example.com/products/tablets",
        "https://shop.example.com/products/accessories",
        "https://shop.example.com/products/laptops/macbook-pro",
        "https://shop.example.com/products/phones/iphone-15",
        "https://shop.example.com/products/tablets/ipad-air",
        "https://shop.example.com/cart",
        "https://shop.example.com/checkout",
        "https://shop.example.com/account/login",
        "https://shop.example.com/account/profile",
        "https://shop.example.com/search?q=laptop",
        "https://shop.example.com/campaign/black-friday",
        "https://shop.example.com/blog/latest-tech",
        "https://shop.example.com/support",
        "https://shop.example.com/contact"
    ]
    
    # Different types of user events
    EVENT_TYPES = [
        "page_view",
        "click",
        "add_to_cart",
        "remove_from_cart",
        "purchase",
        "search",
        "login",
        "logout",
        "signup",
        "product_view"
    ]
    
    DEVICE_TYPES = ["desktop", "mobile", "tablet"]
    BROWSERS = ["Chrome", "Firefox", "Safari", "Edge", "Opera"]
    LOCATIONS = ["US", "CA", "UK", "AU", "DE", "FR", "JP", "IN", "BR", "MX"]
    
    def __init__(self, logger: logging.Logger):
        self.logger = logger
        self.active_sessions = {}
        self.user_pool = {}
        
    def generate_user_id(self) -> str:
        """Generate realistic user ID."""
        return f"user_{fake.random_int(min=10000, max=99999)}"
    
    def generate_session_id(self, user_id: str) -> str:
        """Generate session ID for user."""
        return f"{user_id}_session_{fake.random_int(min=1000, max=9999)}"
    
    def get_next_page_for_user(self, user_id: str, current_page: str) -> str:
        """Generate realistic next page based on user journey."""
        if user_id not in self.user_pool:
            self.user_pool[user_id] = {
                'behavior_type': random.choice(['browser', 'buyer', 'returning', 'mobile_user']),
                'current_page': None
            }
        
        behavior = self.user_pool[user_id]['behavior_type']
        
        # Different user behaviors lead to different page transitions
        if behavior == 'buyer' and current_page == "/cart":
            return random.choice(["/checkout"] + self.PAGE_URLS)
        elif behavior == 'browser' and 'products' in current_page:
            return random.choice([p for p in self.PAGE_URLS if 'products' in p])
        else:
            return random.choice(self.PAGE_URLS)
    
    def generate_event(self, user_id: Optional[str] = None) -> ClickstreamEvent:
        """Generate a single clickstream event."""
        # Generate or reuse user ID
        if not user_id or random.random() < 0.1:  # 10% chance of new user
            user_id = self.generate_user_id()
        
        # Generate or continue session
        if user_id not in self.active_sessions or random.random() < 0.2:  # 20% new session
            session_id = self.generate_session_id(user_id)
            self.active_sessions[user_id] = {
                'session_id': session_id,
                'start_time': datetime.now(timezone.utc),
                'current_page': self.PAGE_URLS[0]
            }
        
        session = self.active_sessions[user_id]
        session_id = session['session_id']
        
        # Get current and next page
        current_page = session['current_page']
        next_page = self.get_next_page_for_user(user_id, current_page)
        session['current_page'] = next_page
        
        # Generate event type based on context
        if next_page == "/cart":
            event_type = random.choice(["page_view", "click", "add_to_cart"])
        elif next_page == "/checkout":
            event_type = random.choice(["page_view", "purchase", "click"])
        elif "products" in next_page:
            event_type = random.choice(["page_view", "product_view", "click"])
        else:
            event_type = random.choice(self.EVENT_TYPES)
        
        # Generate metadata based on event type
        metadata = {}
        if event_type == "search":
            metadata = {"search_term": fake.word(), "results_count": random.randint(0, 100)}
        elif event_type in ["add_to_cart", "purchase"]:
            metadata = {"product_id": f"prod_{fake.random_int(min=1000, max=9999)}", 
                       "price": round(random.uniform(10.0, 2000.0), 2)}
        elif event_type == "click":
            metadata = {"element_id": f"btn_{fake.word()}", "element_type": "button"}
        
        event = ClickstreamEvent(
            user_id=user_id,
            session_id=session_id,
            page_url=next_page,
            event_type=event_type,
            timestamp=datetime.now(timezone.utc).isoformat(),
            device_type=random.choice(self.DEVICE_TYPES),
            location=random.choice(self.LOCATIONS),
            browser=random.choice(self.BROWSERS),
            referrer=current_page if current_page != next_page else "",
            duration_seconds=round(random.uniform(0.5, 120.0), 2),
            metadata=metadata
        )
        
        return event

class StreamProducer:
    """Handles streaming events to Kafka or Kinesis."""
    
    def __init__(self, config: Dict, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self.kafka_producer = None
        self.kinesis_client = None
        
        # Initialize streaming client based on config
        stream_type = config.get('stream_type', 'kafka').lower()
        
        if stream_type == 'kafka' and KAFKA_AVAILABLE:
            self._setup_kafka()
        elif stream_type == 'kinesis' and KINESIS_AVAILABLE:
            self._setup_kinesis()
        else:
            raise ValueError(f"Stream type '{stream_type}' not supported or dependencies missing")
    
    def _setup_kafka(self):
        """Initialize Kafka producer."""
        kafka_config = self.config.get('kafka', {})
        producer_config = {
            'bootstrap.servers': kafka_config.get('bootstrap_servers', 'localhost:9092'),
            'client.id': 'clickstream_generator'
        }
        
        # Add security config if available
        if kafka_config.get('sasl_username'):
            producer_config.update({
                'security.protocol': 'SASL_SSL',
                'sasl.mechanism': 'PLAIN',
                'sasl.username': kafka_config.get('sasl_username'),
                'sasl.password': kafka_config.get('sasl_password')
            })
        
        self.kafka_producer = Producer(producer_config)
        self.logger.info("Kafka producer initialized")
    
    def _setup_kinesis(self):
        """Initialize Kinesis client."""
        kinesis_config = self.config.get('kinesis', {})
        
        # Initialize boto3 client
        session_kwargs = {}
        if kinesis_config.get('region'):
            session_kwargs['region_name'] = kinesis_config['region']
        
        self.kinesis_client = boto3.client('kinesis', **session_kwargs)
        self.logger.info("Kinesis client initialized")
    
    def send_event(self, event: ClickstreamEvent) -> bool:
        """Send event to configured stream."""
        event_json = json.dumps(asdict(event))
        stream_type = self.config.get('stream_type', 'kafka').lower()
        
        try:
            if stream_type == 'kafka' and self.kafka_producer:
                topic = self.config.get('kafka', {}).get('topic', 'clickstream-events')
                self.kafka_producer.produce(
                    topic=topic,
                    value=event_json.encode('utf-8'),
                    callback=self._kafka_delivery_callback
                )
                self.kafka_producer.flush()
                
            elif stream_type == 'kinesis' and self.kinesis_client:
                stream_name = self.config.get('kinesis', {}).get('stream_name', 'clickstream-events')
                self.kinesis_client.put_record(
                    StreamName=stream_name,
                    Data=event_json,
                    PartitionKey=event.user_id
                )
            
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to send event: {e}")
            return False
    
    def _kafka_delivery_callback(self, err, msg):
        """Kafka delivery callback."""
        if err is not None:
            self.logger.error(f'Message delivery failed: {err}')
        else:
            self.logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}]')

def load_config(config_path: str = "config/kafka_config.yml") -> Dict:
    """Load configuration from YAML file."""
    try:
        with open(config_path, 'r') as f:
            config = yaml.safe_load(f)
        return config
    except FileNotFoundError:
        logging.warning(f"Config file {config_path} not found. Using defaults.")
        return {
            'stream_type': 'kafka',
            'kafka': {
                'bootstrap_servers': 'localhost:9092',
                'topic': 'clickstream-events'
            },
            'events_per_second': 10,
            'duration_minutes': 60
        }

def main():
    """Main function to run the event generator."""
    parser = argparse.ArgumentParser(description='Generate clickstream events')
    parser.add_argument('--config', default='config/kafka_config.yml', 
                       help='Configuration file path')
    parser.add_argument('--duration', type=int, default=60,
                       help='Duration in minutes to generate events')
    parser.add_argument('--rate', type=int, default=10,
                       help='Events per second')
    parser.add_argument('--log-level', default='INFO',
                       choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'])
    
    args = parser.parse_args()
    
    # Setup logging
    logger = setup_logging('clickstream_generator', args.log_level)
    
    # Load configuration
    config = load_config(args.config)
    config['events_per_second'] = args.rate
    config['duration_minutes'] = args.duration
    
    logger.info(f"Starting clickstream event generator with config: {config}")
    
    try:
        # Initialize components
        generator = EventGenerator(logger)
        producer = StreamProducer(config, logger)
        
        # Generate events
        events_count = 0
        start_time = time.time()
        end_time = start_time + (args.duration * 60)
        
        logger.info(f"Generating events for {args.duration} minutes at {args.rate} events/second")
        
        while time.time() < end_time:
            batch_start = time.time()
            
            # Generate batch of events
            for _ in range(args.rate):
                event = generator.generate_event()
                if producer.send_event(event):
                    events_count += 1
                
                if time.time() >= end_time:
                    break
            
            # Log progress
            elapsed = time.time() - start_time
            if events_count % 100 == 0:  # Every 100 events
                logger.info(f"Generated {events_count} events in {elapsed:.1f}s")
            
            # Sleep to maintain rate
            batch_time = time.time() - batch_start
            sleep_time = max(0, 1.0 - batch_time)
            time.sleep(sleep_time)
        
        logger.info(f"Event generation completed. Total events: {events_count}")
        
    except KeyboardInterrupt:
        logger.info("Event generation interrupted by user")
    except Exception as e:
        logger.error(f"Event generation failed: {e}")
        raise

if __name__ == "__main__":
    main()

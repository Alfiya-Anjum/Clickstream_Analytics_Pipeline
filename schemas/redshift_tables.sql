-- Redshift Table Schemas for Clickstream Analytics Pipeline
-- Optimized for performance with appropriate sort and distribution keys

-- Create database and schema
CREATE DATABASE IF NOT EXISTS clickstream_db;
CREATE SCHEMA IF NOT EXISTS analytics;

-- 1. Raw Clickstream Events Table
-- Stores all raw clickstream events for detailed analysis
CREATE TABLE IF NOT EXISTS clickstream_raw (
    event_id VARCHAR(50) NOT NULL,
    user_id VARCHAR(50) NOT NULL,
    session_id VARCHAR(100) NOT NULL,
    page_url VARCHAR(500) NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    event_timestamp TIMESTAMP NOT NULL,
    device_type VARCHAR(20),
    location VARCHAR(10),
    browser VARCHAR(50),
    referrer VARCHAR(500),
    duration_seconds DECIMAL(10,2),
    metadata VARCHAR(MAX),
    processing_timestamp TIMESTAMP DEFAULT GETDATE(),
    year VARCHAR(4),
    month VARCHAR(2),
    day VARCHAR(2),
    hour VARCHAR(2)
)
SORTKEY(event_timestamp, user_id)
DISTKEY(user_id);

-- 2. Page-Based Aggregations
-- Aggregated metrics per page per minute
CREATE TABLE IF NOT EXISTS clickstream_aggregates (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    page_url VARCHAR(500) NOT NULL,
    clicks_count INTEGER NOT NULL,
    unique_users INTEGER NOT NULL,
    unique_sessions INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT GETDATE()
)
SORTKEY(window_start, page_url)
DISTKEY(page_url);

-- 3. Active Users Metrics
-- Track active users in time windows
CREATE TABLE IF NOT EXISTS active_users_metrics (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    active_users INTEGER NOT NULL,
    active_sessions INTEGER NOT NULL,
    total_events INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT GETDATE()
)
SORTKEY(window_start)
DISTSTYLE ALL;

-- 4. Device and Location Analytics
-- Device and geographic analytics
CREATE TABLE IF NOT EXISTS device_location_analytics (
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    device_type VARCHAR(20) NOT NULL,
    location VARCHAR(10) NOT NULL,
    event_count INTEGER NOT NULL,
    unique_users INTEGER NOT NULL,
    avg_duration DECIMAL(10,2),
    created_at TIMESTAMP DEFAULT GETDATE()
)
SORTKEY(window_start, device_type, location)
DISTKEY(location);

-- 5. Top Pages Analytics
-- Pre-calculated top-performing pages
CREATE TABLE IF NOT EXISTS top_pages_analytics (
    date_key DATE NOT NULL,
    hour_key INTEGER NOT NULL,
    page_url VARCHAR(500) NOT NULL,
    total_clicks INTEGER NOT NULL,
    unique_users INTEGER NOT NULL,
    avg_duration DECIMAL(10,2),
    conversion_rate DECIMAL(5,4),
    page_rank INTEGER,
    created_at TIMESTAMP DEFAULT GETDATE()
)
SORTKEY(date_key, hour_key, page_rank)
DISTKEY(page_url);

-- 6. User Journey Analytics
-- Track user paths and conversions
CREATE TABLE IF NOT EXISTS user_journey_analytics (
    user_id VARCHAR(50) NOT NULL,
    session_id VARCHAR(100) NOT NULL,
    journey_start TIMESTAMP NOT NULL,
    journey_end TIMESTAMP,
    page_count INTEGER,
    conversion_events INTEGER,
    total_duration DECIMAL(10,2),
    entry_page VARCHAR(500),
    exit_page VARCHAR(500),
    device_type VARCHAR(20),
    location VARCHAR(10),
    created_at TIMESTAMP DEFAULT GETDATE()
)
SORTKEY(user_id, journey_start)
DISTKEY(user_id);

-- 7. Real-time Dashboard Metrics
-- Aggregated metrics for dashboard display
CREATE TABLE IF NOT EXISTS dashboard_metrics (
    metric_date DATE NOT NULL,
    metric_hour INTEGER NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    metric_value DECIMAL(15,2) NOT NULL,
    metric_label VARCHAR(200),
    created_at TIMESTAMP DEFAULT GETDATE()
)
SORTKEY(metric_date, metric_hour, metric_name)
DISTSTYLE ALL;

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_clickstream_raw_user_session 
ON clickstream_raw(user_id, session_id, event_timestamp);

CREATE INDEX IF NOT EXISTS idx_clickstream_raw_page_url 
ON clickstream_raw(page_url, event_timestamp);

CREATE INDEX IF NOT EXISTS idx_aggregates_window 
ON clickstream_aggregates(window_start, window_end);

-- Insert sample data for initial setup
INSERT INTO dashboard_metrics (metric_date, metric_hour, metric_name, metric_value, metric_label)
VALUES 
    (CURRENT_DATE, EXTRACT(hour FROM GETDATE()), 'total_active_users', 0, 'Total Active Users Current Hour'),
    (CURRENT_DATE, EXTRACT(hour FROM GETDATE()), 'total_page_views', 0, 'Total Page Views Current Hour'),
    (CURRENT_DATE, EXTRACT(hour FROM GETDATE()), 'conversion_rate', 0, 'Overall Conversion Rate');

-- Grant permissions (adjust based on your security requirements)
GRANT SELECT, INSERT, UPDATE ON clickstream_raw TO public;
GRANT SELECT, INSERT, UPDATE ON clickstream_aggregates TO public;
GRANT SELECT, INSERT, UPDATE ON active_users_metrics TO public;
GRANT SELECT, INSERT, UPDATE ON device_location_analytics TO public;
GRANT SELECT, INSERT, UPDATE ON top_pages_analytics TO public;
GRANT SELECT, INSERT, UPDATE ON user_journey_analytics TO public;
GRANT SELECT, INSERT, UPDATE ON dashboard_metrics TO public;

-- Comments for documentation
COMMENT ON TABLE clickstream_raw IS 'Raw clickstream events from web analytics';
COMMENT ON TABLE clickstream_aggregates IS 'Minute-level aggregations by page URL';
COMMENT ON TABLE active_users_metrics IS 'Active users per 10-minute window';
COMMENT ON TABLE device_location_analytics IS 'Device and location-based analytics';
COMMENT ON TABLE top_pages_analytics IS 'Top performing pages by hour';
COMMENT ON TABLE user_journey_analytics IS 'Complete user journey tracking';
COMMENT ON TABLE dashboard_metrics IS 'Real-time dashboard metrics';

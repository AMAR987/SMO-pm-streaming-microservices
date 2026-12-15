import os

WRITER_CONFIG = {
    
    "bootstrap_servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "10.1.3.85:29093"
    ),
    "group_id": os.getenv(
        "KAFKA_GROUP_ID", "n-writer-test-group"
    ),
    "kafka_topic": os.getenv(
        "KAFKA_TOPIC", "DECODED_PERF"
    ),
    "auto_offset_reset": "earliest",
    "security_protocol": "SASL_PLAINTEXT",
    "sasl_mechanism": "PLAIN",
    "sasl_username": os.getenv("KAFKA_USERNAME", "admin"),
    "sasl_password": os.getenv(
        "KAFKA_PASSWORD", "admin_secret"
    ),


    "url": os.getenv("INFLUX_URL", "http://influxdb:8086"),
    "token": os.getenv("INFLUX_TOKEN", "ym6sR-YQo8w1uGkNiAHAPbyMAlud5-4exgNBbRmmHoKIeonJQEphHqfrihqc-9QvX7LgTQXOckelop47B1Rx7A=="),
    "org": os.getenv("INFLUX_ORG", "org"),
    "bucket": os.getenv("INFLUX_BUCKET", "streaming_pm_bucket"),


    "buffer_size": 10000,
    "kafka_batch_size": 50,
    "kafka_chunk_size": 50,
    "poll_timeout": 1.0,
    "retry_delay": 5,
    "restart_delay": 5,
    "batch_size": 1000,
    "batch_wait_ms": 50,

    "flush_interval": 1000,
    "retry_interval": 5000,
    "max_retries": 5,
    "timeout": 10000,
    "connection_pool_maxsize": 10,
}
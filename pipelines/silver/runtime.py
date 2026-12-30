"""Small local Spark runtime with a PostgreSQL JDBC catalog and MinIO S3FileIO."""

import os
from pyspark.sql import SparkSession


def spark_session():
    catalog = {
        "": "org.apache.iceberg.spark.SparkCatalog",
        ".catalog-impl": "org.apache.iceberg.jdbc.JdbcCatalog",
        ".uri": os.environ.get("CATALOG_JDBC_URI", "jdbc:postgresql://silver-catalog:5432/iceberg"),
        ".jdbc.user": os.environ.get("CATALOG_USER", "iceberg"),
        ".jdbc.password": os.environ.get("CATALOG_PASSWORD", "iceberg_dev_password"),
        ".warehouse": f's3://{os.environ.get("SILVER_BUCKET", "shopnova-silver")}/warehouse',
        ".io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        ".s3.endpoint": "http://" + os.environ.get("MINIO_ENDPOINT", "minio:9000"),
        ".s3.path-style-access": "true",
        ".s3.access-key-id": os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
        ".s3.secret-access-key": os.environ.get("MINIO_SECRET_KEY", "minioadmin"),
        ".client.region": "us-east-1",
    }
    builder = (SparkSession.builder.appName("ShopNova Silver CDC")
               .master(os.environ.get("SPARK_MASTER", "local[2]"))
               .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false")
               .config("spark.driver.memory", "1g"))
    for key, value in catalog.items():
        builder = builder.config("spark.sql.catalog.lake" + key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

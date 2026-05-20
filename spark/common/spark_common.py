import psycopg2
from pyspark.sql import DataFrame, SparkSession
from airflow.operators.bash import BashOperator

POSTGRES_HOST = "postgres"
POSTGRES_PORT = 5432

ML_DB = "ML"

POSTGRES_USER = "admin"
POSTGRES_PASSWORD = "admin"

POSTGRES_DRIVER = "org.postgresql.Driver"


def spark_submit_task(
        task_id: str,
        application: str,
        dag,
        jars: str = "/opt/spark/jars/postgresql.jar",
        master: str = "local[*]",
):
    return BashOperator(
        task_id=task_id,
        bash_command=f"""
        cd /opt/airflow && \
        /opt/spark/bin/spark-submit \
          --master {master} \
          --jars {jars} \
          {application}
        """,
        env={
            "JAVA_HOME": "/usr/lib/jvm/java-17",
            "SPARK_HOME": "/opt/spark",
            "PYSPARK_PYTHON": "python3",
            "SPARK_LOCAL_IP": "127.0.0.1",
            "PYTHONPATH": "/opt/airflow",
        },
        dag=dag,
    )


def get_spark_session(app_name: str, use_s3: bool = False) -> SparkSession:
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.sql.adaptive.enabled", "true")
    )

    if use_s3:
        builder = builder \
            .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
            .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
            .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
            .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def get_jdbc_url(database: str) -> str:
    return f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{database}"


def get_tables_list() -> list:
    conn = psycopg2.connect(
        host="postgres",
        port=5432,
        dbname="raw",
        user="admin",
        password="admin"
    )

    cur = conn.cursor()
    cur.execute("""
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_type = 'BASE TABLE'
                """)
    tables = [row[0] for row in cur.fetchall()]

    cur.close()
    conn.close()

    return tables

def read_table(spark: SparkSession, database: str, table_name: str) -> DataFrame:
    return (
        spark.read.format("jdbc")
        .option("url", get_jdbc_url(database))
        .option("dbtable", table_name)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", POSTGRES_DRIVER)
        .option("fetchsize", "1000")
        .load()
    )

def get_jdbc_properties() -> dict:
    return {
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
        "driver": POSTGRES_DRIVER,
    }

def write_table(df: DataFrame, database: str, table_name: str, mode: str = "overwrite") -> None:
    jdbc_url = get_jdbc_url(database)
    properties = get_jdbc_properties()

    if mode == "overwrite":
        try:
            truncate_table(database, table_name)
        except Exception as e:
            print(f"Note: could not truncate {table_name}: {e}")

    df.write.jdbc(url=jdbc_url, table=table_name, mode=mode, properties=properties)

def truncate_table(database: str, table_name: str) -> None:
    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=database,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )
    conn.autocommit = True

    try:
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {table_name};")
    finally:
        conn.close()


def write_table_to_s3(
    df: DataFrame,
    bucket: str,
    path: str,
    file_format: str = "parquet",
    mode: str = "overwrite",
    partition_cols: list = None,
) -> None:
    s3_path = f"s3a://{bucket}/{path}".rstrip("/") + "/"

    writer = df.write.mode(mode).format(file_format)

    if partition_cols:
        valid_cols = [col for col in partition_cols if col in df.columns]
        if valid_cols:
            writer = writer.partitionBy(*valid_cols)
            if len(valid_cols) < len(partition_cols):
                missing = set(partition_cols) - set(valid_cols)
                print(f"Warning: Partition columns {missing} not found. Writing without them.")
        else:
            print(f"Warning: None of the partition columns {partition_cols} exist. Writing without partitioning.")

    writer.save(s3_path)

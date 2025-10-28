from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime

SNOWFLAKE_CONN_ID = "snowflake_conn"

@task
def create_tables():
    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()
    try:
        cursor.execute("BEGIN;")

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS PRATHMESH_1.RAW.user_session_channel (
                userId VARCHAR(32) NOT NULL,
                sessionId VARCHAR(32) PRIMARY KEY,
                channel VARCHAR(32) DEFAULT 'direct'
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS PRATHMESH_1.RAW.session_timestamp (
                sessionId VARCHAR(32) PRIMARY KEY,
                ts TIMESTAMP
            );
        """)

        cursor.execute("""
            CREATE OR REPLACE STAGE PRATHMESH_1.RAW.blob_stage
            URL = 's3://s3-geospatial/readonly/'
            FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');
        """)

        cursor.execute("COMMIT;")
        print("Tables created successfully.")
    except Exception as e:
        cursor.execute("ROLLBACK;")
        print(f"Error while table creation: {e}")
        raise


@task
def load_data():
    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()
    try:
        cursor.execute("BEGIN;")

        cursor.execute("""
            COPY INTO PRATHMESH_1.RAW.user_session_channel
            FROM @PRATHMESH_1.RAW.blob_stage/user_session_channel.csv;
        """)

        cursor.execute("""
            COPY INTO PRATHMESH_1.RAW.session_timestamp
            FROM @PRATHMESH_1.RAW.blob_stage/session_timestamp.csv;
        """)

        cursor.execute("COMMIT;")
        print("Data loaded successfully.")
    except Exception as e:
        cursor.execute("ROLLBACK;")
        print(f"Error while data load: {e}")
        raise


with DAG(
    dag_id="Create_and_Load",
    start_date=datetime(2024, 10, 26),
    schedule="@daily",
    catchup=False,
    tags=["ETL", "Create-and-Load"]
) as dag:
    create = create_tables()
    load = load_data()

    create >> load 

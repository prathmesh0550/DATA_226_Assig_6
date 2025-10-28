from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime

SNOWFLAKE_CONN_ID = "snowflake_conn"

@task
def build_session_summary():
    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        cursor.execute("BEGIN;")

        cursor.execute("""
            CREATE SCHEMA IF NOT EXISTS PRATHMESH_1.ANALYTICS;
        """)

        cursor.execute("""
            CREATE OR REPLACE TABLE PRATHMESH_1.ANALYTICS.session_summary AS
            WITH uc AS (
                SELECT userId, sessionId, channel
                FROM PRATHMESH_1.RAW.user_session_channel
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY sessionId
                    ORDER BY userId
                ) = 1
            ),
            st AS (
                SELECT sessionId, ts
                FROM PRATHMESH_1.RAW.session_timestamp
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY sessionId
                    ORDER BY ts DESC
                ) = 1
            )
            SELECT
                uc.userId,
                uc.sessionId,
                uc.channel,
                st.ts
            FROM uc
            INNER JOIN st USING (sessionId);
        """)

        cursor.execute("""
            ALTER TABLE PRATHMESH_1.ANALYTICS.session_summary
            ADD CONSTRAINT session_summary_uniq UNIQUE (sessionId) NOT ENFORCED;
        """)

        cursor.execute("COMMIT;")
        print("ANALYTICS.session_summary completed successfully.")
    except Exception as e:
        cursor.execute("ROLLBACK;")
        print(f"Error while building session_summary: {e}")
        raise


@task
def dq_check_no_duplicates():
    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        cursor.execute("BEGIN;")

        cursor.execute("""
            WITH dups AS (
                SELECT sessionId, COUNT(*) AS c
                FROM PRATHMESH_1.ANALYTICS.session_summary
                GROUP BY sessionId
                HAVING COUNT(*) > 1
            )
            SELECT COUNT(*) FROM dups;
        """)
        dup_count = cursor.fetchone()[0]

        cursor.execute("COMMIT;")

        if dup_count and dup_count > 0:
            raise ValueError(
                f"Data quality failed: {dup_count} duplicate sessionId(s) in ANALYTICS.session_summary"
            )
        print("No duplicate sessionId values.")
    except Exception as e:
        try:
            cursor.execute("ROLLBACK;")
        except Exception:
            pass
        print(f"Error during DQ check: {e}")
        raise

with DAG(
    dag_id="ELT_JOIN",
    start_date=datetime(2024, 10, 26),
    schedule="@daily",
    catchup=False,
    tags=["ELT", "JOIN Tables"],
) as dag:
    build = build_session_summary()
    duplicate = dq_check_no_duplicates()
    build >> duplicate

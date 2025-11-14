# =============================================================================
#
#                         My First Airflow DAG
#
# Description:
#   This DAG orchestrates the complete daily data pipeline.
#   1. Generates data files every hour.
#   2. At the end of the day, uploads the collected data to HDFS.
#   3. Finally, it makes the new data available in Impala by adding a partition.
#
# =============================================================================

import pendulum

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator

# This is the main definition of your pipeline
with DAG(
    dag_id="daily_etl_pipeline",
    start_date=pendulum.datetime(2025, 8, 29, tz="UTC"),
    schedule_interval="0 0 * * *",  # This will run once a day at midnight UTC.
    catchup=False,
    tags=["etl_pipeline"],
    doc_md="""
    ## Daily Data Pipeline
    This DAG orchestrates the full ETL process for our daily data.
    """
) as dag:
    # --- Task 1: Generate the Data ---
    # We will simulate the hourly job by just running it once as the first step.
    # NOTE: In a real-world scenario, you might have a separate DAG for the hourly job.
    task_get_data = BashOperator(
        task_id="run_data_generator",
        bash_command="/appdata/scripts/getData.sh ",
        # Note: We've removed the logging redirection (>>) because Airflow
        # captures all logs automatically for each task. This is a huge benefit!
    )

    # --- Task 2: Upload to HDFS ---
    task_upload_hdfs = BashOperator(
        task_id="upload_files_to_hdfs",
        bash_command="/appdata/scripts/uploadToHdfs.sh ",
    )

    # --- Task 3: Add Impala Partition ---
    task_add_partition = BashOperator(
        task_id="add_impala_partition",
        bash_command="/appdata/scripts/uploadToImp.sh ", # Assuming this is the correct script name
    )

    # --- Define the Task Dependencies ---
    # This is the most important part! It tells Airflow the correct order to run the tasks.
    # The '>>' is called the "bitwise right shift" operator, used here to set dependencies.
    task_get_data >> task_upload_hdfs >> task_add_partition


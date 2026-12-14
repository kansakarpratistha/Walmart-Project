from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState

import time

@dag
def orchestrate():
    @task
    def ingest_cdc():
        ws = WorkspaceClient(
            host="YourHostURL",
            token="YourAccessToken"
        )

        job_trigger = ws.jobs.run_now(job_id="YourJobID")

        print(job_trigger)

        while True:
            job_status = ws.jobs.get_run(job_trigger.run_id)
            print(f"Job status: {job_status.state.life_cycle_state}, Result state: {job_status.state.result_state}")
            if job_status.state.life_cycle_state in [RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED, RunLifeCycleState.INTERNAL_ERROR]:
                if job_status.state.result_state == RunResultState.SUCCESS:
                    print("Job completed successfully.")
                    break
                else:
                    raise Exception(f"Job failed with state: {job_status.state.result_state}")
            time.sleep(5)  # Wait for 5 seconds before checking the status again
        return "CDC data ingested"

    @task.bash
    def clean_target():
        return "rm -rf /opt/airflow/walmart_project/target && rm -rf /opt/airflow/walmart_project/logs"

    @task.bash
    def source_freshness():
        #manually set working dir using 'cd'
        return "cd /opt/airflow/walmart_project && dbt source freshness"

    #or using BashOperator
    # source_freshness = BashOperator(
        
    #     task_id='source_freshness',
    #     cwd='/opt/airflow/walmart_project',
    #     bash_command='dbt source freshness'
    # )
    silver_technical = BashOperator(
        task_id='silver_technical',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select silver_t'
    )

    silver_technical_tests = BashOperator(
        task_id='silver_technical_tests',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt test --select silver_t'
    )

    silver_business = BashOperator(
        task_id='silver_business',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select silver_b'
    )

    silver_business_tests = BashOperator(
        task_id='silver_business_tests',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt test --select silver_b'
    )

    gold_ephemeral = BashOperator(
        task_id='gold_ephemeral',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select gold/ephemeral'
    )

    gold_dimensions = BashOperator(
        task_id='gold_dimensions',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt snapshot'
    )

    gold_facts = BashOperator(
        task_id='gold_facts',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select gold/facts'
    )

    ingest_cdc() >> clean_target() >> source_freshness() >> silver_technical >> silver_technical_tests >> silver_business >> silver_business_tests >> gold_ephemeral >> gold_dimensions >> gold_facts

orchestrate_dag = orchestrate()
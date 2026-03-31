from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Interview-Tipp: SLA (Service Level Agreement) und Retries sind extrem wichtig 
# in Produktion. Das zeigt Seniorität.
default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': False,
    'email_on_failure': True, # Wichtig für PagerDuty/Alerting
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'retail_data_lake_daily_etl',
    default_args=default_args,
    description='End-to-end pipeline for retail data lake',
    schedule_interval='@daily', # Läuft einmal pro Nacht
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['retail', 'gold_layer', 'analytics'],
) as dag:

    # 1. Bronze to Silver (ETL)
    # In Produktion würden wir hier SparkSubmitOperator nutzen, aber für 
    # das Portfolio-Repo demonstrieren wir die Logik via BashOperator.
    run_bronze_to_silver = BashOperator(
        task_id='bronze_to_silver_etl',
        bash_command='python /opt/airflow/src/jobs/bronze_to_silver.py',
    )

    # 2. Silver to Gold (DWH)
    run_silver_to_gold = BashOperator(
        task_id='silver_to_gold_dwh',
        bash_command='python /opt/airflow/src/jobs/silver_to_gold.py',
    )

    # 3. Data Quality Gate (Pytest)
    # Der Job stoppt hier, falls die Tests fehlschlagen! Dashboards bleiben sicher.
    run_data_quality_checks = BashOperator(
        task_id='data_quality_gate',
        bash_command='pytest /opt/airflow/tests/test_data_quality.py',
    )

    # 4. Analytics & BI
    generate_dashboard = BashOperator(
        task_id='generate_kpi_dashboard',
        bash_command='python /opt/airflow/src/analytics/generate_kpi_report.py',
    )

    # Definition der Abhängigkeiten (Pipeline DAG)
    run_bronze_to_silver >> run_silver_to_gold >> run_data_quality_checks >> generate_dashboard
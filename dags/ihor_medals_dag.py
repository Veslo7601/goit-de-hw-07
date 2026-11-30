import random
import time
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule

CONN_ID = "goit_mysql_db_ihor"
TABLE = "neo_data.ihor_medal_counts"
SOURCE = "olympic_dataset.athlete_event_results"
MEDALS = ["Bronze", "Silver", "Gold"]
DELAY_SECONDS = 10  # < 30 -> сенсор пройде; > 30 (напр. 35) -> сенсор впаде


def pick_medal():
    medal = random.choice(MEDALS)
    print(f"Picked medal: {medal}")
    return medal  # повернене значення потрапляє в XCom


def choose_branch(ti):
    medal = ti.xcom_pull(task_ids="pick_medal")
    return f"calc_{medal}"  # task_id гілки, яку треба запустити


def wait():
    print(f"Sleeping {DELAY_SECONDS} s...")
    time.sleep(DELAY_SECONDS)


with DAG(
    dag_id="ihor_medals_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["ihor", "hw07"],
) as dag:

    # 1. Створення таблиці
    create_table = MySqlOperator(
        task_id="create_table",
        mysql_conn_id=CONN_ID,
        sql=f"""
            CREATE TABLE IF NOT EXISTS {TABLE} (
                id INT AUTO_INCREMENT PRIMARY KEY,
                medal_type VARCHAR(10),
                count INT,
                created_at DATETIME
            );
        """,
    )

    # 2. Випадковий вибір медалі
    pick = PythonOperator(
        task_id="pick_medal",
        python_callable=pick_medal,
    )

    # 3. Розгалуження
    branch = BranchPythonOperator(
        task_id="branch",
        python_callable=choose_branch,
    )

    # 4. Підрахунок медалей і запис результату
    calc_tasks = [
        MySqlOperator(
            task_id=f"calc_{medal}",
            mysql_conn_id=CONN_ID,
            sql=f"""
                INSERT INTO {TABLE} (medal_type, count, created_at)
                SELECT '{medal}', COUNT(*), NOW()
                FROM {SOURCE}
                WHERE medal = '{medal}';
            """,
        )
        for medal in MEDALS
    ]

    # 5. Затримка (запускається, якщо успішна хоча б одна гілка)
    delay = PythonOperator(
        task_id="delay",
        python_callable=wait,
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # 6. Сенсор: найновіший запис не старший за 30 секунд
    check_recent = SqlSensor(
        task_id="check_recent_record",
        conn_id=CONN_ID,
        sql=f"""
            SELECT TIMESTAMPDIFF(SECOND, MAX(created_at), NOW()) <= 30
            FROM {TABLE};
        """,
        mode="poke",
        poke_interval=5,
        timeout=30,
    )

    create_table >> pick >> branch >> calc_tasks >> delay >> check_recent


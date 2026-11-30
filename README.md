# ДЗ 7 — Apache Airflow: DAG з розгалуженням і сенсором

DAG: [`dags/ihor_medals_dag.py`](dags/ihor_medals_dag.py)
Airflow 2.5.0 локально в Docker ([`docker-compose.yaml`](docker-compose.yaml)), дані — MySQL GoIT (connection `goit_mysql_db_ihor`).

```
create_table ─► pick_medal ─► branch ─┬─► calc_Bronze ─┐
                                      ├─► calc_Silver ─┼─► delay ─► check_recent_record
                                      └─► calc_Gold ───┘
```

| № | Task | Що робить |
|---|---|---|
| 1 | `create_table` | `MySqlOperator`: `CREATE TABLE IF NOT EXISTS neo_data.ihor_medal_counts` (id AUTO_INCREMENT PK, medal_type, count, created_at) |
| 2 | `pick_medal` | `PythonOperator`: `random.choice(['Bronze', 'Silver', 'Gold'])`, результат передається через XCom |
| 3 | `branch` | `BranchPythonOperator`: бере медаль з XCom і запускає лише відповідну гілку, решта — skipped |
| 4 | `calc_Bronze` / `calc_Silver` / `calc_Gold` | `MySqlOperator`: `INSERT ... SELECT '<medal>', COUNT(*), NOW() FROM olympic_dataset.athlete_event_results WHERE medal = '<medal>'` |
| 5 | `delay` | `PythonOperator` з `time.sleep(n)`, `trigger_rule=ONE_SUCCESS` — запускається, якщо успішна одна з трьох гілок |
| 6 | `check_recent_record` | `SqlSensor`: `TIMESTAMPDIFF(SECOND, MAX(created_at), NOW()) <= 30`, poke кожні 5 с, timeout 30 с |

## Результати

### Успішні запуски (різні гілки)

![Graph — успішний запуск](screenshots/1_graph_success.png)

![Grid — кілька запусків](screenshots/2_grid_runs.png)

### Записи в таблиці

| id | medal_type | count | created_at |
|---|---|---|---|
| 1 | Silver | 42827 | 2026-11-30 20:40:03 |
| 2 | Bronze | 44189 | 2026-11-30 20:41:18 |
| 3 | Silver | 42827 | 2026-11-30 20:41:39 |
| 4 | Gold | 43564 | 2026-11-30 20:42:03 |
| 5 | Bronze | 44189 | 2026-11-30 20:42:41 |

### Сенсор

- `time.sleep(10)` → найновіший запис молодший за 30 с → сенсор **success**.
- `time.sleep(35)` → запис старший за 30 с → сенсор **failed** (`AirflowSensorTimeout`).

![Сенсор — success](screenshots/3_sensor_success.png)

![Сенсор — failed](screenshots/4_sensor_failed.png)

## Запуск

```powershell
docker compose up airflow-init
docker compose up -d
# UI: http://localhost:8080 (airflow / airflow)
# Admin → Connections: goit_mysql_db_ihor (MySQL, 217.61.57.46:3306)
```

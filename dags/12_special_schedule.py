from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.events import EventsTimetable

special_dates = EventsTimetable(
    event_dates=[
        datetime(2026, 1, 1),
        datetime(2026, 2, 14),
        datetime(2026, 3, 8),
        datetime(2026, 4, 5),
    ]
)

@dag(
    schedule=special_dates,
    start_date=datetime(year=2026, month=1, day=1, tz="Asia/Taipei"),
    end_date=datetime(year=2026, month=4, day=30, tz="Asia/Taipei"),
    catchup=True
)
def special_schedule_dag():
    
    @task.python
    def special_event_task(**kwargs):
        execution_date = kwargs['execution_date']
        print(f"Running special event task for date: {execution_date}")
        
    special_event_task()
    
# Instantiate the DAG, so that Airflow can discover it
special_schedule_dag()
from airflow.sdk import dag, task
from pendulum import datetime
import pendulum
from airflow.timetables.trigger import CronTriggerTimetable

@dag(
    dag_id="scheduler_cron_dag",
    start_date=datetime(year=2026, month=1, day=1, tz="Asia/Taipei"),
    schedule=CronTriggerTimetable(cron="0 9-16 * * 1-5", timezone="Asia/Taipei"), # Run every hour from 9 AM to 4 PM
    is_paused_upon_creation=False, # Set to False to enable the DAG immediately after creation
    catchup=False, # Set to False to only run the DAG for the latest schedule and not backfill
)
def scheduler_cron_dag():
    
    @task.python
    def first_task():
        # print time now using pendulum
        
        now = pendulum.now("Asia/Taipei")
        
        print(f"This is the first task. Time now: {now}")
        
    @task.python
    def second_task():
        print("This is the second task")
    
    @task.python
    def third_task():
        print("This is the third task")
    
    first_task() >> second_task() >> third_task()
    
# Instantiate the DAG, so that Airflow can discover it
scheduler_cron_dag()
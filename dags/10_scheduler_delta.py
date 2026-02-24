from airflow.sdk import dag, task
from pendulum import datetime, duration
import pendulum
from airflow.timetables.trigger import DeltaTriggerTimetable
# This DAG demonstrates how to use the DeltaTriggerTimetable to schedule a DAG to run every 3 days.
# The difference between CronTriggerTimetable and DeltaTriggerTimetable is that CronTriggerTimetable schedules the DAG based on a cron expression, while DeltaTriggerTimetable schedules the DAG based on a time delta. 
# In this example, we will use DeltaTriggerTimetable to schedule the DAG to run every 3 days.
# The reason why we use DeltaTriggerTimetable instead of CronTriggerTimetable is that we want to schedule the DAG to run every 3 days, which is not possible with CronTriggerTimetable.


@dag(
    dag_id="scheduler_delta_dag",
    start_date=datetime(year=2026, month=1, day=1, tz="Asia/Taipei"),
    schedule=DeltaTriggerTimetable(delta=duration(days=3)), # Run every hour from 9 AM to 4 PM
    is_paused_upon_creation=False, # Set to False to enable the DAG immediately after creation
    catchup=False, # Set to False to only run the DAG for the latest schedule and not backfill
)
def scheduler_delta_dag():
    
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
scheduler_delta_dag()
from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.interval import CronDataIntervalTimetable

# The difference between CronDataIntervalTimetable and CronTriggerTimetable is that CronDataIntervalTimetable schedules the DAG based on a cron expression and provides a data interval for each run, 
# while CronTriggerTimetable schedules the DAG based on a cron expression but does not provide a data interval for each run.
# The data interval provided by CronDataIntervalTimetable can be used to determine the time range for which the DAG run is responsible, which can be useful for tasks that need to process data for a specific time range.

@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="Asia/Taipei"), # Run daily at midnight
    start_date=datetime(year=2026, month=2, day=12, tz="Asia/Taipei"),
    end_date=datetime(year=2026, month=2, day=15, tz="Asia/Taipei"),
    catchup=True, # Set to True to run the DAG for all past schedules since the start date
)
def incremental_load_dag():
    
    @task.python
    def incremental_data_fetch(**kwargs):
        date_interval_start = kwargs["data_interval_start"]
        date_interval_end = kwargs["data_interval_end"]
        print(f"Fetching data from {date_interval_start} to {date_interval_end}")
        
    @task.bash
    def incremental_data_process():
        # the double curly braces {{ }} are used to access the data interval variables in the bash command
        # this use jinja templating to access the data interval variables and print them in the bash command
        return "echo 'Processing incremental data for interval: start = {{ data_interval_start }}, end = {{ data_interval_end }}'"
        
    fetch_task = incremental_data_fetch()
    process_task = incremental_data_process()
    fetch_task >> process_task
    
# Instantiate the DAG, so that Airflow can discover it
incremental_load_dag()
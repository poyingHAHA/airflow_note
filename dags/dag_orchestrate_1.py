from airflow.sdk import dag, task

@dag(
    dag_id="orchestrate_1_dag",
)
def orchestrate_1_dag():
    
    @task.python
    def first_task():
        print("This is the first task")
        
    @task.python
    def second_task():
        print("This is the second task")
    
    @task.python
    def third_task():
        print("This is the third task")
    
    first_task() >> second_task() >> third_task()
    
# Instantiate the DAG, so that Airflow can discover it
orchestrate_1_dag()
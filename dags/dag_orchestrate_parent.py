from dag_orchestrate_1 import orchestrate_1_dag
from dag_orchestrate_2 import orchestrate_2_dag
from airflow.sdk import dag, task

@dag
def orchestrate_parent_dag():
    
    @task.python
    def start_task():
        print("This is the start task")
        
    @task.python
    def end_task():
        print("This is the end task")
    
    @task
    def orchestrate_1():
        print("This is the orchestrate 1 task")
        orchestrate_1_dag()
    
    @task
    def orchestrate_2():
        print("This is the orchestrate 2 task")
        orchestrate_2_dag()
    
    start = start_task()
    end = end_task()
    
    start >> orchestrate_1() >> orchestrate_2() >> end
    
# Instantiate the DAG, so that Airflow can discover it
orchestrate_parent_dag()
from airflow.sdk import dag, task

@dag(
    dag_id="operator_dag",
)
def operator_dag():
    
    @task.python
    def first_task():
        print("This is the first task")
        
    @task.python
    def second_task():
        print("This is the second task")
    
    @task.bash
    def third_task():
        return "echo \"This is the third task\""
    
    first_task() >> second_task() >> third_task()
    
# Instantiate the DAG, so that Airflow can discover it
operator_dag()
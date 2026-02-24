from airflow.sdk import dag, task


@dag(
    dag_id="xcoms_auto_dag",
)
def xcoms_auto_dag():
    
    @task.python
    def first_task():
        return "This is the first task"
        
    @task.python
    def second_task(first_task_result):
        print(first_task_result)
        return "This is the second task"
    
    @task.bash
    def third_task(second_task_result):
        print(second_task_result)
        return "echo \"This is the third task\""
    
    @task.python
    def final_task(third_task_result):
        print(third_task_result)
    
    first_task_result = first_task()
    second_task_result = second_task(first_task_result)
    third_task_result = third_task(second_task_result)
    final_task(third_task_result)
    
    # first_task() >> second_task() >> third_task() >> final_task()

# Instantiate the DAG, so that Airflow can discover it
xcoms_auto_dag()
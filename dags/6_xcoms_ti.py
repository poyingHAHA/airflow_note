from airflow.sdk import dag, task


@dag(
    dag_id="xcoms_ti_dag",
)
def xcoms_ti_dag():
    
    @task.python
    def first_task(**kwargs):
        ti = kwargs["ti"]
        ti.xcom_push(key="return_result", value="This is the first task")
        return "This is the first task"
        
    @task.python
    def second_task( **kwargs):
        ti = kwargs["ti"]
        first_task_result = ti.xcom_pull(key="return_result")
        ti.xcom_push(key="return_result", value="This is the second task")
    
    @task.bash
    def third_task(**kwargs):
        ti = kwargs["ti"]
        second_task_result = ti.xcom_pull(task_ids="second_task", key="return_result")
        print(second_task_result)
        return "echo \"This is the third task\""
    
    first_task_result = first_task()
    second_task_result = second_task()
    third_task_result = third_task()
    
    first_task_result >> second_task_result >> third_task_result
    
    # first_task() >> second_task() >> third_task() >> final_task()

# Instantiate the DAG, so that Airflow can discover it
xcoms_ti_dag()
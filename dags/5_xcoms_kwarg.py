from airflow.sdk import dag, task

@dag(
    dag_id="xcoms_kwarg_dag",
)
def xcoms_kwarg_dag():
    
    @task.python
    def first_task():
        return {
            "message": "This is the first task",
            "number": 1
        }
    
    @task.python
    def second_task(first_task_result):
        print(first_task_result["message"])
        print(f"The number is: {first_task_result['number']}")
        return {
            "message": "This is the second task",
            "number": first_task_result["number"] + 1
        }
    
    @task.bash
    def third_task(second_task_result):
        return f"""
        echo '{{
            "message": "This is the third task",
            "number": {second_task_result["number"] + 1}
        }}'
        """
    
    @task.python
    def final_task(third_task_result):
        print(third_task_result)
    
    first_task_result = first_task()
    second_task_result = second_task(first_task_result)
    third_task_result = third_task(second_task_result)
    final_task(third_task_result)

# Instantiate the DAG, so that Airflow can discover it
xcoms_kwarg_dag()
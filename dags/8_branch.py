from airflow.sdk import dag, task

@dag(
    dag_id="branch_dag",
)
def branch_dag():
    
    @task.python
    def extract_task(**kwargs):
        print("Extracting data...")
        ti = kwargs["ti"]
        extracted_data_dict = {
            "api_extracted_data": [1,2,3],
            "db_extracted_data": [4,5,6],
            "s3_extracted_data": [7,8,9],
            "weekend_flag": "false"
        }
        ti.xcom_push(key="return_value", value=extracted_data_dict)
    
    @task.python
    def transform_api_task(**kwargs):
        ti = kwargs["ti"]
        extracted_data_dict = ti.xcom_pull(task_ids="extract_task", key="return_value")['api_extracted_data']
        print("Transforming data...")
        transformed_data = [x*10 for x in extracted_data_dict]
        ti.xcom_push(key="return_value", value=transformed_data)
        
    @task.python
    def transform_db_task(**kwargs):
        ti = kwargs["ti"]
        extracted_data_dict = ti.xcom_pull(task_ids="extract_task", key="return_value")['db_extracted_data']
        print("Transforming data...")
        transformed_data = [x*100 for x in extracted_data_dict]
        ti.xcom_push(key="return_value", value=transformed_data)
    
    @task.python
    def transform_s3_task(**kwargs):
        ti = kwargs["ti"]
        extracted_data_dict = ti.xcom_pull(task_ids="extract_task", key="return_value")['s3_extracted_data']
        print("Transforming data...")
        transformed_data = [x*1000 for x in extracted_data_dict]
        ti.xcom_push(key="return_value", value=transformed_data)
    
    @task.bash
    def load_task(**kwargs):
        ti = kwargs["ti"]
        transformed_api_data = ti.xcom_pull(task_ids="transform_api_task", key="return_value")
        transformed_db_data = ti.xcom_pull(task_ids="transform_db_task", key="return_value")
        transformed_s3_data = ti.xcom_pull(task_ids="transform_s3_task", key="return_value")
        print("Loading data...")
        return f"echo 'API: {transformed_api_data}, DB: {transformed_db_data}, S3: {transformed_s3_data}'"
    
    @task.bash
    def weekend_task(**kwargs):
        print("It's the weekend! No need to load data.")
        return "echo 'It's the weekend! No need to load data.'"
    
    @task.branch
    def branch_task(**kwargs):
        ti = kwargs["ti"]
        extracted_data_dict = ti.xcom_pull(task_ids="extract_task", key="return_value")
        weekend_flag = extracted_data_dict["weekend_flag"]
        if weekend_flag == "true":
            return "weekend_task"
        else:
            return "load_task"
    
    extracted_data = extract_task()
    transformed_api_data = transform_api_task()
    transformed_db_data = transform_db_task()
    transformed_s3_data = transform_s3_task()
    load_task = load_task()
    weekend_task = weekend_task()
    branch_task = branch_task()
    
    
    extracted_data >> [transformed_api_data, transformed_db_data, transformed_s3_data] >> branch_task >> [load_task, weekend_task]
    
    
# Instantiate the DAG, so that Airflow can discover it
branch_dag()
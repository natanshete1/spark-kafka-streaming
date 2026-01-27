from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# הגדרות ברירת מחדל ל-DAG
default_args = {
    'owner': 'Natan',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 27),
    'email': ['natan@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# הגדרת ה-DAG
with DAG(
    'setup_car_dimensions_v1',
    default_args=default_args,
    description='A simple DAG to setup car data dimensions',
    schedule_interval=None,  # לא רץ אוטומטית, רק ידנית
    catchup=False,
    tags=['spark', 'setup'],
) as dag:

    # משימה 1: הדפסת הודעת פתיחה
    t1 = BashOperator(
        task_id='print_start',
        bash_command='echo "Starting Car Data Setup..."',
    )

    # משימה 2: הרצת סקריפט המודלים (Spark)
    # שים לב: אנחנו משתמשים בנתיב המלא בתוך הקונטיינר
    t2_models = BashOperator(
        task_id='setup_models',
        bash_command='python3 /home/developer/spark-kafka-streaming/src/setup/ex1_models.py',
    )

    # משימה 3: הרצת סקריפט הצבעים
    t3_colors = BashOperator(
        task_id='setup_colors',
        bash_command='python3 /home/developer/spark-kafka-streaming/src/setup/ex2_colors.py',
    )

    # משימה 4: הרצת סקריפט הרכבים (תלוי בקודמים)
    t4_cars = BashOperator(
        task_id='setup_cars',
        bash_command='python3 /home/developer/spark-kafka-streaming/src/setup/ex3_cars.py',
    )

    # הגדרת סדר הריצה:
    # t1 -> (t2 + t3 במקביל) -> t4
    t1 >> [t2_models, t3_colors] >> t4_cars
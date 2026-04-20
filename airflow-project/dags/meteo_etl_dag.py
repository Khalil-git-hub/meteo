from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import json

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
}

# 🔹 Fonction d'extraction
def extract_weather_data():
    API_KEY = "633f3f65e85e9cdecf699e129bb349a9"
    CITY = "Paris"

    url = f"http://api.openweathermap.org/data/2.5/weather?q={CITY}&appid={API_KEY}"

    response = requests.get(url)

    if response.status_code == 200:
        data = response.json()

        with open('/tmp/weather_raw.json', 'w') as f:
            json.dump(data, f)

        print("Données extraites avec succès !")
    else:
        raise Exception(f"Erreur API : {response.status_code}")

# 🔹 Création du DAG
with DAG(
    dag_id='meteo_etl_pipeline',
    default_args=default_args,
    schedule='@daily',
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract_weather',
        python_callable=extract_weather_data
    )
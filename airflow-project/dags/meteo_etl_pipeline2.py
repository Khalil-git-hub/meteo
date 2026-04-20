from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import json
import pandas as pd
import os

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

# 🔹 Fonction de transformation
def transform_weather_data():
    with open('/tmp/weather_raw.json') as f:
        data = json.load(f)

    city = data['name']
    temperature = data['main']['temp']
    feels_like = data['main']['feels_like']
    humidity = data['main']['humidity']
    description = data['weather'][0]['description']

    temperature_c = temperature - 273.15
    feels_like_c = feels_like - 273.15

    df = pd.DataFrame([{
        'city': city,
        'temperature': temperature_c,
        'feels_like': feels_like_c,
        'humidity': humidity,
        'description': description
    }])

    df.to_csv('/tmp/weather_clean.csv', index=False)

    print("Transformation terminée !")

# 🔹 Fonction de chargement (Jour 3)
def load_weather_data():
    file_path = '/tmp/weather_clean.csv'
    history_path = '/tmp/weather_history.csv'

    # Lire le CSV transformé
    df = pd.read_csv(file_path)

    # Ajouter timestamp
    df['timestamp'] = datetime.now()

    # Ajouter dans historique
    if os.path.exists(history_path):
        df.to_csv(history_path, mode='a', header=False, index=False)
    else:
        df.to_csv(history_path, index=False)

    print("Chargement terminé (historique mis à jour) !")

# 🔹 Création du DAG
with DAG(
    dag_id='meteo_etl_pipeline2',
    default_args=default_args,
    schedule='@daily',
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract_weather',
        python_callable=extract_weather_data
    )

    transform_task = PythonOperator(
        task_id='transform_weather',
        python_callable=transform_weather_data
    )

    load_task = PythonOperator(
        task_id='load_weather',
        python_callable=load_weather_data
    )

    # 🔗 Dépendance complète
    extract_task >> transform_task >> load_task
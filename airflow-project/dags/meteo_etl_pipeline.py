from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import json
import pandas as pd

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
    # Lire le fichier JSON
    with open('/tmp/weather_raw.json') as f:
        data = json.load(f)

    # Extraire les informations utiles
    city = data['name']
    temperature = data['main']['temp']
    feels_like = data['main']['feels_like']
    humidity = data['main']['humidity']
    description = data['weather'][0]['description']

    # Conversion Kelvin → Celsius
    temperature_c = temperature - 273.15
    feels_like_c = feels_like - 273.15

    # Création du DataFrame
    df = pd.DataFrame([{
        'city': city,
        'temperature': temperature_c,
        'feels_like': feels_like_c,
        'humidity': humidity,
        'description': description
    }])

    # Sauvegarde en CSV
    df.to_csv('/tmp/weather_clean.csv', index=False)

    print("Transformation terminée !")

# 🔹 Création du DAG
with DAG(
    dag_id='meteo_etl_pipeline1',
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

    # 🔗 Dépendance
    extract_task >> transform_task
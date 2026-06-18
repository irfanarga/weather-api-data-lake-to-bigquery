from airflow import DAG
from datetime import datetime, timedelta
from airflow.providers.http.sensors.http import HttpSensor
import json
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.python import PythonOperator
import pandas as pd
from datetime import datetime
import os
from google.cloud import bigquery

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "/home/irfanargaprasetya67/airscholar/Dev/Projects/Python/weather-api/project-3f821565-2e89-4a5c-b4d-14ed2783dd19.json"

def kelvin_to_fahrenheit(temp_in_kelvin):
    temp_in_fahrenheit = (temp_in_kelvin - 273.15) * (9/5) + 32
    return temp_in_fahrenheit

def transform_load_data(task_instance):
    # 1. Extract via XCom
    data = task_instance.xcom_pull(task_ids="extract_weather_data")
    city = data["name"]
    weather_description = data["weather"][0]["description"]
    temp_farenheit = kelvin_to_fahrenheit(data["main"]["temp"])
    feels_like_farenheit = kelvin_to_fahrenheit(data["main"]["feels_like"])
    min_temp_farenheit = kelvin_to_fahrenheit(data["main"]["temp_min"])
    max_temp_farenheit = kelvin_to_fahrenheit(data["main"]["temp_max"])
    pressure = data["main"]["pressure"]
    humidity = data["main"]["humidity"]
    wind_speed = data["wind"]["speed"]
    time_of_record = datetime.utcfromtimestamp(data["dt"] + data["timezone"])
    sunrise_time = datetime.utcfromtimestamp(data["sys"]["sunrise"] + data["timezone"])
    sunset_time = datetime.utcfromtimestamp(data["sys"]["sunset"] + data["timezone"])

    # 2. Transform ke Dictionary & DataFrame
    transfromed_data = {
        "City": city,
        "Description": weather_description,
        "Temperature_F": temp_farenheit,
        "Feels_Like_F": feels_like_farenheit,
        "Minimum_Temperature_F": min_temp_farenheit,
        "Maximum_Temperature_F": max_temp_farenheit,
        "Pressure": pressure,
        "Humidity": humidity,
        "Wind_Speed": wind_speed,
        "Time_of_Record": time_of_record,
        "Sunrise_Local_Time": sunrise_time,
        "Sunset_Local_Time": sunset_time
    }

    transformed_data_list = [transfromed_data]
    df_data = pd.DataFrame(transformed_data_list)

    now = datetime.now()
    dt_string = now.strftime("%d%m%Y%H%M%S")
    
    bucket_name = "weather-api-bucket-irfan"
    gcs_path = f"gs://{bucket_name}/current_weather_data_portland_{dt_string}.csv"
    
    # STEP 1: Tetap simpan file CSV ke GCS Bucket terlebih dahulu
    print(f"Menyimpan data ke GCS: {gcs_path}")
    df_data.to_csv(gcs_path, index=False)
    print("Upload ke GCS sukses!")


    # STEP 2: AMBIL DARI BUCKET DAN SIMPAN KE BIGQUERY
    project_id = "project-3f821565-2e89-4a5c-b4d" 
    dataset_id = "weather_dataset"           
    table_id = "portland_weather_history"    
    table_ref = f"{project_id}.{dataset_id}.{table_id}"

    print(f"Menghubungkan ke BigQuery untuk menarik data dari URI: {gcs_path}")
    bq_client = bigquery.Client()

    # Konfigurasi khusus untuk membaca file dari GCS
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV, # Beritahu BigQuery bahwa formatnya adalah CSV
        skip_leading_rows=1,                     # WAJIB: Lewati baris pertama (header/nama kolom) agar tidak ikut ter-input sebagai data
        write_disposition="WRITE_APPEND",        # Data baru akan terus ditambahkan di baris bawah
        autodetect=True                          # Skema kolom dideteksi otomatis berdasarkan file CSV
    )

    # PERUBAHAN UTAMA: Menggunakan load_table_from_uri
    bq_job = bq_client.load_table_from_uri(
        gcs_path,       # Menggunakan path gs:// yang ada di GCS, bukan df_data lagi
        table_ref, 
        job_config=job_config
    )
    
    bq_job.result()  # Menunggu proses pemindahan data dari GCS ke BigQuery selesai
    print("Data dari GCS Bucket sukses dimasukkan ke Google BigQuery!")


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email': ['myemail@domain.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5)
}

with DAG(
        'weather_dag',
        default_args=default_args,
        schedule_interval='@daily',
        catchup=False
    ) as dag:
    
    is_weather_api_ready = HttpSensor(
        task_id = 'is_weather_api_ready',
        http_conn_id = 'weathermap_api',
        endpoint = '/data/2.5/weather?q=Portland&appid=83cb88732cbb5b2aacf03c34e2f36888'
    )

    extract_weather_data = SimpleHttpOperator(
        task_id = 'extract_weather_data',
        http_conn_id = 'weathermap_api',
        endpoint = '/data/2.5/weather?q=Portland&appid=83cb88732cbb5b2aacf03c34e2f36888',
        method = 'GET',
        response_filter = lambda response: json.loads(response.text),
        log_response = True
    )

    transform_load_weather_data = PythonOperator(
        task_id = 'transform_load_weather_data',
        python_callable = transform_load_data
    )

    is_weather_api_ready >> extract_weather_data >> transform_load_weather_data
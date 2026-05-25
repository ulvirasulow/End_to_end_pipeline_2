import os
import csv
import logging
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

def check_files_sensor(**ctx):
    run_date = ctx["ds"].replace("-", "") 
    data_dir = Variable.get("fuel_data_dir", default_var="/opt/airflow/data/incoming")
    stations = Variable.get("fuel_stations", default_var=["ST001", "ST002", "ST003", "ST004", "ST005"], deserialize_json=True)
    
    missing = [s for s in stations if not os.path.exists(f"{data_dir}/{s}_{run_date}.csv")]
    if missing:
        logging.info(f"fayl gelmeyib: {missing}")
        return False
    return True

def load_raw_bulk(**ctx):
    run_date = ctx["ds"].replace("-", "")
    data_dir = Variable.get("fuel_data_dir", default_var="/opt/airflow/data/incoming")
    stations = Variable.get("fuel_stations", default_var=["ST001", "ST002", "ST003", "ST004", "ST005"], deserialize_json=True)
    pg_conn  = Variable.get("fuel_pg_conn", default_var="fuelco_postgres")
    
    hook = PostgresHook(postgres_conn_id=pg_conn)
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    insert_query = """
        INSERT INTO raw.fuel_sales
            (station_id, fuel_type, liters_sold, sale_time, sale_date, source_file)
        VALUES %s
    """
    
    data_to_insert = []
    for station in stations:
        path = f"{data_dir}/{station}_{run_date}.csv"
        if not os.path.exists(path):
            continue
            
        with open(path) as f:
            for row in csv.DictReader(f):
                sale_date = row["sale_time"].split(" ")[0]
                
                data_to_insert.append((
                    row["station_id"],
                    row["fuel_type"],
                    float(row["liters_sold"]),
                    row["sale_time"],
                    sale_date,
                    os.path.basename(path)
                ))
                
    if data_to_insert:
        execute_values(cursor, insert_query, data_to_insert)
        conn.commit()
        logging.info(f"ugurla yazildi: {len(data_to_insert)} setir")
        
    cursor.close()
    conn.close()

def validate_mart_data(**ctx):
    run_date = ctx["ds"]
    pg_conn  = Variable.get("fuel_pg_conn", default_var="fuelco_postgres")
    stations = Variable.get("fuel_stations", default_var=["ST001", "ST002", "ST003", "ST004", "ST005"], deserialize_json=True)
    
    hook = PostgresHook(postgres_conn_id=pg_conn)
    cnt, total_liters = hook.get_records(
        "SELECT COUNT(*), COALESCE(SUM(total_liters_sold), 0) "
        "FROM mart.daily_station_summary WHERE sale_date = %s",
        parameters=[run_date])[0]
        
    assert cnt == len(stations), f"stansiya sayi duzgun deyil: {cnt}"
    assert total_liters > 0, "satis yoxdu"
    logging.info(f"{cnt} stansiya, {total_liters} litr")
from airflow import DAG
import re
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
from utils.google_conn import sheet_connection
from utils.clean_columns import make_unique_col, normanize_phone, parse_to_json

def exract_from_sheet():
    _, worksheet = sheet_connection("sk-inverter-leads","raw_hive")

    data = worksheet.get("A1:W")

    df = pd.DataFrame(data[1:], columns=data[0])

    df.columns = make_unique_col(df.columns)

    return df

#clean and tansfrom data

def clean_google_data():
    df = exract_from_sheet()
    
    df = df.fillna("")

    df.columns = [
        c.replace("\xa0"," ").strip().lower().replace(" ", "_").replace('-', '_')
        for c in df.columns
    ]

    df = df.rename(columns={
        "unnamed": "logged_at",
        "ticket__escalation_timestamp": "escalated_at",
        "ticket__escalation_timestamp_1": "follow_up_date",
        "unnamed_1": "cc_agent",
        "additional_cc_comment": "cc_follow_up_comment",
        "additional_cc_comment_1": "team_leader",
        "feedback___inverter_team": "feedback_inverter_team"
    })

    df['progress'] = df["progress"].apply(lambda x: "Open" if x in ("N/A","n/a","na","") else x)

    df["team_leader"] = df["team_leader"].apply(lambda x: "Not assigned" if x in ("N/A","") else x)

    final_info = df[(df["ticket_id"].notna()) & (df["customer_primary_phone"].notna())]

    return final_info


def load_to_sheet():

    df = clean_google_data()

    #select the lasted unique submits
    datetime_cols = ["logged_at", "escalated_at", "follow_up_date"]

    for col in datetime_cols:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors='coerce')



    df["customer_primary_phone"] = df["customer_primary_phone"].apply(normanize_phone)


    df.dropna(subset=["customer_primary_phone"], inplace=True)


    df = df.sort_values(by="logged_at", ascending=False)


   
    phone_counts = df["customer_primary_phone"].value_counts()

    df["lead_count_per_customer"] = df["customer_primary_phone"].map(phone_counts)


    for col in datetime_cols:
        if col in df.columns:
            df[col] = df[col].dt.strftime('%Y-%m-%d %H:%M:%S')



    df = df.applymap(parse_to_json)

    _, worksheet = sheet_connection("sk-inverter-leads","clean_raw")

    worksheet.clear()

    headers = df.columns.tolist()
    rows = df.values.tolist()

    worksheet.update([headers] + rows)

    print("Sheet update successfully!")





default_args = {
    "ower":"alex_juma",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
  dag_id="sk_inverter_leads",
  start_date=datetime(2026,3,21),
  schedule_interval="@hourly",
  catchup=False

) as dag:
    
    extract = PythonOperator(
        task_id="fetch_google_sheet",
        python_callable=exract_from_sheet
    )

    transform = PythonOperator(
        task_id="transform_google_data",
        python_callable=clean_google_data
    )

    load = PythonOperator(
        task_id="load_final_data",
        python_callable= load_to_sheet
    )


    extract >> transform >> load


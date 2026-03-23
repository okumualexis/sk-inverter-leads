import gspread
from google.oauth2.service_account import Credentials
from gspread.exceptions import SpreadsheetNotFound, WorksheetNotFound
import os


def sheet_connection(sheet_name, tab_name):
    try:
        creds_file = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS","/opt/airflow/credentials/creds.json")

        scope = [
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive"
        ]

        creds = Credentials.from_service_account_file(creds_file, scopes=scope)

        client = gspread.authorize(creds)

        sheet = client.open(sheet_name)
        worksheet = sheet.worksheet(tab_name)

        return sheet, worksheet
    
    except SpreadsheetNotFound:
        raise ValueError(f"spreadshet ${sheet_name} not found or not readable by service_account")
    except WorksheetNotFound:
        raise ValueError(f"Worksheet ${tab_name} not foun in ${sheet_name}")


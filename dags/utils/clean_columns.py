from collections import Counter
import re
import pandas as pd

def make_unique_col(columns):
    counts = Counter()
    new_cols = []

    for col in columns:
        col = str(col).strip()

        if col == '':
            col = 'Unnamed'

        counts[col] += 1

        if counts[col] == 1:
            new_cols.append(col)
        else:
            new_cols.append(f"{col}_{counts[col] - 1}")

    return new_cols

def normalize_phone(phone):
  
    if pd.isna(phone):
        return None

    phone_num = re.sub(r'\D', '', str(phone))

    # Handle Kenyan formats
    if phone_num.startswith('0') and len(phone_num) == 10:
        return "254" + phone_num[1:]
    
    elif phone_num.startswith(('7', '1')) and len(phone_num) == 9:
        return "254" + phone_num
    
    elif phone_num.startswith('254') and len(phone_num) == 12:
        return phone_num
    
    # Invalid / unexpected format
    return None

def parse_to_json(val):
    if pd.isna(val):
        return ""
    
    if isinstance(val, float) and val == float('inf') or val == float('-inf'):
        return ""
    
    return str(val) if isinstance(val, pd.Timestamp) else val

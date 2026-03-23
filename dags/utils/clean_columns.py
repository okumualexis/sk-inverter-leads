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

def normanize_phone(phone):

    if pd.isna(phone):
        return None
    #removes spaces
    phone_num = re.sub(r'\D','', str(phone))

    if phone_num.startswith('0'):
        phone_num = "254" + phone_num[1:]
    elif phone_num.startswith('7') or phone_num.startswith('1'):
        phone_num = "254" + phone_num

    else:
        return phone_num
    
    return phone_num

def parse_to_json(val):
    if pd.isna(val):
        return ""
    
    if isinstance(val, float) and val == float('inf') or val == float('-inf'):
        return ""
    
    return str(val) if isinstance(val, pd.Timestamp) else val

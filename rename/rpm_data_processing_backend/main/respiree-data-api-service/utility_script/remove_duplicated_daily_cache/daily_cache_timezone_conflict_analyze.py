import os
import sys
import boto3
import pandas as pd


SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))
from all_functions import lib_settings as settings

def analyze_csv_group_by_date_and_offset(csv_path):

    df = pd.read_csv(csv_path)
    required_cols = ['userId', 'datetime_local', 'utc_offset']
    for col in required_cols:
        if col not in df.columns:
            print(f"ERROR: Column '{col}' is missing in CSV.")
            return

    datetime_local_recovered_rows =[]
    utc_offset_recovered_rows =[]
    
    # Recover missing datetime_local or utc_offset using available columns
    for i, row in df.iterrows():
        datetime_local = row.get('datetime_local')
        utc_offset = row.get('utc_offset')
        datetime_updated = row.get('dateTimeUpdated')
        
        is_datetime_local_missing = pd.isna(datetime_local) or str(datetime_local).strip() == ''
        is_utc_offset_missing = pd.isna(utc_offset) or str(utc_offset).strip() == ''
        
        # Case 1: utc_offset exists but datetime_local is missing
        if not is_utc_offset_missing and is_datetime_local_missing:
            if pd.notna(datetime_updated):
                offset_str = str(utc_offset).strip()
                try:
                    offset_hours = int(offset_str.split(':')[0])
                    offset_minutes = int(offset_str.split(':')[1]) if ':' in offset_str else 0
                    recovered_datetime = pd.to_datetime(datetime_updated) + pd.Timedelta(hours=offset_hours, minutes=offset_minutes)
                    df.at[i, 'datetime_local'] = recovered_datetime
                    print(f"RECOVERED: index={i}, userId={row.get('userId')}, datetime_local from dateTimeUpdated + utc_offset={offset_str}")
                    datetime_local_recovered_rows.append(df.loc[i].to_dict())
                except Exception as e:
                    print(f"ERROR recovering datetime_local at index={i}: {e}")
        
        # Case 2: datetime_local exists but utc_offset is missing
        elif not is_datetime_local_missing and is_utc_offset_missing:
            if pd.notna(datetime_updated):
                try:
                    local_dt = pd.to_datetime(datetime_local)
                    updated_dt = pd.to_datetime(datetime_updated)
                    offset_delta = local_dt - updated_dt
                    total_seconds = int(offset_delta.total_seconds())
                    hours = total_seconds // 3600
                    minutes = abs(total_seconds % 3600) // 60
                    derived_offset = f"{hours:+03d}:{minutes:02d}"
                    df.at[i, 'utc_offset'] = derived_offset
                    print(f"RECOVERED: index={i}, userId={row.get('userId')}, utc_offset={derived_offset} from datetime_local - dateTimeUpdated")
                    utc_offset_recovered_rows.append(df.loc[i].to_dict())
                except Exception as e:
                    print(f"ERROR recovering utc_offset at index={i}: {e}")
    
     

    # Remove rows where datetime_local and utc_offset are missing, keep them in a separate dataframe
    missing_rows = []
    valid_indices = []
    for i, row in df.iterrows():
        missing_datetime = pd.isna(row.get('datetime_local')) or str(row.get('datetime_local')).strip() == ''
        missing_offset = pd.isna(row.get('utc_offset')) or str(row.get('utc_offset')).strip() == ''

        if missing_datetime or missing_offset:
            missing_rows.append(row)
            print(f"REMOVED (missing): index={i}, userId={row.get('userId')}, datetime_local={row.get('datetime_local')}, utc_offset={row.get('utc_offset')}")
        else:
            valid_indices.append(i)

    df_missing_cols = pd.DataFrame(missing_rows) if missing_rows else pd.DataFrame(columns=df.columns) # need to delete this and recalculate later
    df = df.loc[valid_indices].reset_index(drop=True)


    df['datetime_local'] = pd.to_datetime(df['datetime_local'], errors='coerce')
    df['dateTimeUpdated'] = pd.to_datetime(df['dateTimeUpdated'], errors='coerce')
    df['date'] = df['datetime_local'].dt.date
    grouped = df.groupby(['userId', 'date'])

    rows_not_deleted = []  # groups with a single row
    rows_to_delete = []    # groups with duplicates

    # Get all records with duplication in the new df
    # Case 1: Has 1 or more duplicate with different utc_offset --> df_conflict
    # Case 2: utc_offset and datetime_local missing --> df_missing_cols
    # Case 3: No duplicate, do nothing

    # For case 1:
    #    1. Group by userId and date
    #    2. Re-calculate daily cache for -1, 0, +1 day based on date (from datetime_local)
    #    3. Delete old rows with userId and date

    # For case 2:
    #    1. Re-calculate daily cache for -1, 0, +1 day based on date (from dateTimeUpdated)
    #    2. Delete old rows with userId and dateTimeUpdated


    for (user, day), group in grouped:
        group_copy = group.copy()
        if len(group_copy) > 1:
            print(f"Duplicated record ({len(group_copy)}), user ID={user}, date={day}")
            rows_to_delete.append(group_copy)
        else:
            rows_not_deleted.append(group_copy)

    df_conflict = pd.concat(rows_to_delete, ignore_index=True) if rows_to_delete else pd.DataFrame(columns=df.columns)
    df_unique = pd.concat(rows_not_deleted, ignore_index=True) if rows_not_deleted else pd.DataFrame(columns=df.columns)

    print(len(df))
    print(len(df_missing_cols))
    print(len(df_conflict))
    print(len(df_unique))

    df_missing_cols.to_csv("rows_missing_cols.csv")
    df_conflict.to_csv("rows_conflict.csv")


    datetime_local_recovered_df = pd.DataFrame(datetime_local_recovered_rows)
    datetime_local_recovered_df.to_csv("datetime_local_recovered.csv", index=False)

    utc_offset_recovered_df = pd.DataFrame(utc_offset_recovered_rows)
    utc_offset_recovered_df.to_csv("utc_offset_recovered.csv", index=False)

    print("Complete")



if __name__ == "__main__":

    table_name = settings.table_metric_daily_cache
    dynamodb = boto3.resource("dynamodb")
    table = dynamodb.Table(table_name)

    output_file = os.path.join(SCRIPT_DIR, f"daily_cache_data.csv")
    analyze_csv_group_by_date_and_offset(output_file)



# can utc_offset has + or - sign?
# if both datetime_local and utc_offset are missing, re-calculate based on + and - 1 day from dateTimeUpdated

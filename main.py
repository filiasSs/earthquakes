import requests
import pandas as pd
import json
from datetime import datetime, timedelta
from google.cloud import bigquery
from google.cloud.exceptions import NotFound
from google.cloud.bigquery import SchemaField
import os

# BigQuery configuration
PROJECT_ID = "nifty-seat-478309-q5"
DATASET_ID = "earthquake_data"
RAW_TABLE_ID = "earthquakes_raw"

# API parameters
magnitude = "3.0"
limit = 20000
minlatitude = "32"
maxlatitude = "42"
minlongitude = "-125"
maxlongitude = "-114"

# Configuration flags - modify these directly in code
START_DATE = "2018-05-01"  # Set to "YYYY-MM-DD" or None to use watermark in incremental mode
END_DATE = "2018-06-01"  # Set to "YYYY-MM-DD" or None for today
INCREMENTAL_MODE = False  # Set to True for watermark-based incremental loading
USE_UPDATED_AFTER = False  # Set to True to also filter by update timestamp (catches revised events)


def get_watermark(client, project_id, dataset_id, table_id):
    """Get the latest event time (watermark) from raw BigQuery table for incremental loading"""
    try:
        dataset_ref = client.dataset(dataset_id)
        table_ref = dataset_ref.table(table_id)

        try:
            client.get_table(table_ref)
        except NotFound:
            return None

        # Query for max event time (time is stored as STRING, so we need to convert)
        query = f"""
        SELECT MAX(SAFE_CAST(time AS INT64)) as max_time
        FROM `{project_id}.{dataset_id}.{table_id}`
        WHERE time IS NOT NULL
        """
        query_job = client.query(query)
        results = query_job.result()

        for row in results:
            if row.max_time:
                # Convert to milliseconds since epoch for datetime conversion
                return int(row.max_time)
        return None
    except Exception as e:
        print(f"Error getting watermark: {e}")
        return None


def get_earthquake_data(start_time, end_time, magnitude, minlatitude, maxlatitude,
                        minlongitude, maxlongitude, limit, updated_after=None):

    all_features = []
    offset = 1

    while True:
        # Build URL - starttime and endtime are REQUIRED
        url = f"https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&starttime={start_time}&endtime={end_time}&minmagnitude={magnitude}&minlatitude={minlatitude}&maxlatitude={maxlatitude}&minlongitude={minlongitude}&maxlongitude={maxlongitude}&orderby=time-asc&limit={limit}&offset={offset}"

        # Add updatedafter parameter for incremental loading (filters events by update time)
        if updated_after:
            url += f"&updatedafter={updated_after}"
            print(f"🔍 Using updatedafter={updated_after} to fetch only recently updated events")

        try:
            response = requests.get(url)
            if response.status_code == 200:
                data = response.json()
                features = data.get('features', [])

                if not features:
                    break

                all_features.extend(features)
                print(f"Fetched {len(features)} earthquakes (offset {offset}, total: {len(all_features)})")

                metadata = data.get('metadata', {})
                total_count = metadata.get('count', 0)
                if len(all_features) >= total_count or len(features) < limit:
                    break

                offset += limit
            else:
                print(f"Error: Status code {response.status_code}")
                break
        except Exception as e:
            print(f"Error: {e}")
            break

    return all_features


def flatten_features_to_raw_dataframe(features):
    """Flatten all features to DataFrame - convert everything to STRING"""
    records = []

    for feature in features:
        properties = feature.get('properties', {})
        geometry = feature.get('geometry', {})
        coordinates = geometry.get('coordinates', [])

        # Start with basic structure - ALL as strings
        record = {
            'id': str(feature.get('id')) if feature.get('id') is not None else None,
            'feature_type': str(feature.get('type')) if feature.get('type') is not None else None,
        }

        # Add all geometry coordinates - as strings
        record['longitude'] = str(coordinates[0]) if len(coordinates) > 0 and coordinates[0] is not None else None
        record['latitude'] = str(coordinates[1]) if len(coordinates) > 1 and coordinates[1] is not None else None
        record['depth_km'] = str(coordinates[2]) if len(coordinates) > 2 and coordinates[2] is not None else None

        # Add ALL properties from the API response dynamically - as strings
        for key, value in properties.items():
            if value is not None:
                record[key] = str(value)
            else:
                record[key] = None

        # Add derived fields
        time_ms = properties.get('time')
        if time_ms:
            event_datetime = datetime.fromtimestamp(time_ms / 1000)
            record['event_date'] = event_datetime.date()
        else:
            record['event_date'] = None

        record['ingestion_timestamp'] = datetime.utcnow()

        records.append(record)

    # Create DataFrame
    df = pd.DataFrame(records)

    # Filter out records without event_date (required for partitioning)
    if 'event_date' in df.columns:
        df = df[df['event_date'].notna()]

    # Ensure id is not null (required field)
    if 'id' in df.columns:
        df = df[df['id'].notna()]

    # Convert event_date to proper DATE type for BigQuery partitioning
    if 'event_date' in df.columns:
        df['event_date'] = pd.to_datetime(df['event_date']).dt.date

    # Convert ingestion_timestamp to proper datetime
    if 'ingestion_timestamp' in df.columns:
        df['ingestion_timestamp'] = pd.to_datetime(df['ingestion_timestamp'])

    # Convert all other columns to string type (except event_date and ingestion_timestamp)
    for col in df.columns:
        if col not in ['event_date', 'ingestion_timestamp']:
            df[col] = df[col].astype(str)
            # Replace 'nan' strings with None
            df[col] = df[col].replace('nan', None)


    return df


def create_or_update_raw_table(client, project_id, dataset_id, table_id, sample_df):
    """Create or update raw BigQuery table using DataFrame schema"""
    dataset_ref = client.dataset(dataset_id)
    table_ref = dataset_ref.table(table_id)

    # Ensure dataset exists
    try:
        client.get_dataset(dataset_ref)
    except NotFound:
        print(f"Creating dataset '{dataset_id}'...")
        dataset = bigquery.Dataset(dataset_ref)
        dataset.location = "US"
        dataset = client.create_dataset(dataset)
        print(f"Dataset '{dataset_id}' created")

    # Check if table exists
    try:
        table = client.get_table(table_ref)
        print(f"Raw table '{table_id}' already exists - will append data")
        return table_ref
    except NotFound:
        print(f"Creating raw table '{table_id}' with auto-detected schema...")

        # Create a sample with proper types - use first few rows
        sample_for_schema = sample_df.head(1)

        # Configure job for table creation
        job_config = bigquery.LoadJobConfig(
            autodetect=True,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
        )

        # Create table by loading sample data
        print(f"Loading sample data to create table schema...")
        temp_job = client.load_table_from_dataframe(
            sample_for_schema,
            table_ref,
            job_config=job_config
        )
        temp_job.result()

        # Now get the table and add partitioning + clustering
        table = client.get_table(table_ref)
        print(f"Table created, now adding partitioning and clustering...")

        # Get schema from created table
        final_schema = table.schema

        # Delete temporary table
        client.delete_table(table_ref)

        # Create final table with partitioning and clustering
        # Clustering on STRING fields only: id, place
        table = bigquery.Table(table_ref, schema=final_schema)
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="event_date"
        )
        # Only use STRING fields for clustering
        table.clustering_fields = ["id", "place"]

        table = client.create_table(table)

        print(f"✅ Raw table '{table_id}' created successfully")
        print(f"   - Partitioned by: event_date (DAY)")
        print(f"   - Clustered by: id, place")
        print(f"   - All fields stored as STRING (except event_date and ingestion_timestamp)")

    return table_ref


def load_to_raw_table(client, df, project_id, dataset_id, table_id):
    """Load data to raw table using MERGE for idempotent upserts based on id"""
    if df.empty:
        print("No data to load to raw table")
        return

    dataset_ref = client.dataset(dataset_id)
    table_ref = dataset_ref.table(table_id)
    staging_table_id = f"{table_id}_staging"
    staging_table_ref = dataset_ref.table(staging_table_id)

    print(f"Loading {len(df)} rows to staging table...")

    # Create staging table and load data
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        autodetect=False  # Use existing schema
    )

    # Load to staging table
    try:
        job = client.load_table_from_dataframe(df, staging_table_ref, job_config=job_config)
        job.result()
        print(f"✅ Loaded {job.output_rows} rows to staging table '{staging_table_id}'")
    except Exception as e:
        print(f"Error loading to staging table: {e}")
        return

    # Build MERGE statement - update all fields if id matches, insert if not
    # Get all columns except id (which is the join key)
    update_cols = [col for col in df.columns if col != 'id']

    # Build UPDATE SET clause
    update_set = ', '.join([f"target.{col} = source.{col}" for col in update_cols])

    # Build INSERT clause
    insert_cols = ', '.join(df.columns)
    insert_vals = ', '.join([f"source.{col}" for col in df.columns])

    merge_sql = f"""
    MERGE `{project_id}.{dataset_id}.{table_id}` AS target
    USING `{project_id}.{dataset_id}.{staging_table_id}` AS source
    ON target.id = source.id
    WHEN MATCHED THEN
        UPDATE SET {update_set}
    WHEN NOT MATCHED THEN
        INSERT ({insert_cols})
        VALUES ({insert_vals})
    """

    print("Executing MERGE statement (upsert by id)...")
    try:
        query_job = client.query(merge_sql)
        query_job.result()

        # Get statistics
        print(f"✅ MERGE completed successfully!")
        print(
            f"   - Rows modified (updated): {query_job.num_dml_affected_rows if hasattr(query_job, 'num_dml_affected_rows') else 'N/A'}")
    except Exception as e:
        print(f"Error during MERGE: {e}")
        return

    # Clean up staging table
    try:
        client.delete_table(staging_table_ref)
        print(f"🗑️  Deleted staging table '{staging_table_id}'")
    except Exception as e:
        print(f"Warning: Could not delete staging table: {e}")


def get_bigquery_client():
    """Create BigQuery client using Application Default Credentials"""
    from google.auth import default
    from google.auth.exceptions import DefaultCredentialsError

    try:
        credentials, project = default(scopes=["https://www.googleapis.com/auth/bigquery"])
        return bigquery.Client(project=PROJECT_ID, credentials=credentials)
    except DefaultCredentialsError as e:
        print(f"Error: Application Default Credentials not found")
        return None
    except Exception as e:
        print(f"Error creating BigQuery client: {e}")
        return None


def check_authentication():
    """Check if GCP authentication is set up"""
    from google.auth import default
    from google.auth.exceptions import DefaultCredentialsError

    try:
        credentials, project = default()
        print("Found Application Default Credentials")
    except DefaultCredentialsError:
        print("\n[ERROR] Application Default Credentials not found!")
        print("\nTo authenticate:")
        print("Option 1: gcloud auth application-default login")
        print("Option 2: Set GOOGLE_APPLICATION_CREDENTIALS environment variable")
        return False
    except Exception as e:
        print(f"\n[ERROR] Authentication check failed: {e}")
        return False

    client = get_bigquery_client()

    if not client:
        print("\n[ERROR] Could not create BigQuery client")
        return False

    try:
        list(client.list_datasets(max_results=1))
        print("[SUCCESS] Authentication successful!")
        return True
    except Exception as e:
        print(f"\n[ERROR] Authentication failed: {e}")
        return False


def main():
    if not check_authentication():
        print("\nPlease set up authentication before running the pipeline.")
        return

    # Use configuration variables
    start_time = START_DATE if START_DATE else "2018-05-01"
    end_time = END_DATE if END_DATE else datetime.now().strftime("%Y-%m-%d")

    print(f"Fetching data from {start_time} to {end_time}")

    # Fetch earthquake data
    features = get_earthquake_data(
        start_time, end_time, magnitude, minlatitude, maxlatitude,
        minlongitude, maxlongitude, limit
    )

    if not features:
        print("No features found in the response")
        return

    print(f"\nFetched {len(features)} earthquake events")

    # Initialize BigQuery client
    client = get_bigquery_client()
    if not client:
        print("Could not create BigQuery client")
        return

    # Create raw table and load all flattened data
    print("📦 LOADING TO RAW TABLE (All fields as STRING)")


    raw_df = flatten_features_to_raw_dataframe(features)

    if not raw_df.empty:
        print(f"\n✅ Prepared {len(raw_df)} records for raw table")

        # Create table with auto-detected schema
        create_or_update_raw_table(client, PROJECT_ID, DATASET_ID, RAW_TABLE_ID, raw_df)

        # Load data
        load_to_raw_table(client, raw_df, PROJECT_ID, DATASET_ID, RAW_TABLE_ID)
    else:
        print("❌ No valid records for raw table")

    print("\n" + "=" * 60)
    print("SUCCESSFULL!")


if __name__ == "__main__":
    main()

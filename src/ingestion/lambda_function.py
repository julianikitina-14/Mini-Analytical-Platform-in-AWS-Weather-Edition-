import requests
import boto3
import json
import os # Import os for environment variables
from datetime import datetime, timedelta

# Initialize S3 client outside the handler for better performance in Lambda
# Boto3 automatically picks up credentials from Lambda execution role
s3 = boto3.client('s3')

def upload_to_s3(data, bucket_name, object_key):
    """
    Uploads JSON data to an AWS S3 bucket.

    Args:
        data (dict): The dictionary data to be uploaded.
        bucket_name (str): The name of the S3 bucket.
        object_key (str): The S3 object key (path and filename) for the data.
    Returns:
        bool: True if upload is successful, False otherwise.
    """
    try:
        # Convert dictionary data to a JSON string
        json_data = json.dumps(data, indent=4)
        s3.put_object(Bucket=bucket_name, Key=object_key, Body=json_data, ContentType='application/json')
        print(f"Successfully uploaded data to s3://{bucket_name}/{object_key}")
        return True
    except Exception as e:
        print(f"Error uploading data to S3: {e}")
        return False

def get_historical_weather_json(latitude, longitude, start_date, end_date):
    """
    Fetches historical weather data from the Open-Meteo Archive API for a given location and date range,
    returning the raw JSON response.

    Args:
        latitude (float): Latitude of the location.
        longitude (float): Longitude of the location.
        start_date (str): Start date in 'YYYY-MM-DD' format.
        end_date (str): End date in 'YYYY-MM-DD' format.

    Returns:
        dict: The raw JSON response from the API, or None if an error occurs.
    """
    api_url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": [
            "temperature_2m",
            "relative_humidity_2m",
            "rain",
            "snowfall",
            "snow_depth",
            "surface_pressure",
            "wind_speed_10m"
        ],
        "timezone": "Europe/Berlin"
    }

    try:
        response = requests.get(api_url, params=params)
        response.raise_for_status() # Raise an exception for HTTP errors (4xx or 5xx)
        data = response.json() # Keep the raw JSON data
        return data
    except requests.exceptions.RequestException as e:
        print(f"Error fetching data from API: {e}")
        return None
    except ValueError as e:
        print(f"Error parsing JSON response: {e}")
        return None

def lambda_handler(event, context):
    """
    AWS Lambda function handler to fetch historical weather data and upload it to S3.

    Args:
        event (dict): The event dictionary containing input parameters.
                      Expected keys: 'latitude', 'longitude', 'start_date', 'end_date'.
                      If not provided, defaults will be used.
        context (object): The Lambda context object.

    Returns:
        dict: A response dictionary indicating success or failure.
    """
    # Retrieve S3 bucket name from environment variables
    s3_bucket_name = os.environ.get('S3_BUCKET_NAME')

    if not s3_bucket_name:
        print("Error: S3_BUCKET_NAME environment variable not set.")
        return {
            'statusCode': 500,
            'body': json.dumps('S3_BUCKET_NAME environment variable not set.')
        }

    # Extract parameters from the event, or use defaults for demonstration
    latitude = event.get('latitude', 44.804) # Default to Belgrade latitude
    longitude = event.get('longitude', 20.4651) # Default to Belgrade longitude
    start_date = event.get('start_date', '2025-01-01')
    end_date = event.get('end_date', '2025-01-31')

    print(f"Lambda execution for Latitude: {latitude}, Longitude: {longitude}")
    print(f"From {start_date} to {end_date}")

    raw_json_data = get_historical_weather_json(latitude, longitude, start_date, end_date)

    if raw_json_data is not None:
        # Generate a unique object key based on location and date range
        # You might want a more robust naming convention for production
        object_key = f"raw/data.json"

        print(f"Attempting to upload raw JSON data to S3: s3://{s3_bucket_name}/{object_key}")
        if upload_to_s3(raw_json_data, s3_bucket_name, object_key):
            return {
                'statusCode': 200,
                'body': json.dumps(f'Successfully uploaded weather data to s3://{s3_bucket_name}/{object_key}')
            }
        else:
            return {
                'statusCode': 500,
                'body': json.dumps('Failed to upload weather data to S3.')
            }
    else:
        print("Could not retrieve raw JSON data from the API.")
        return {
            'statusCode': 500,
            'body': json.dumps('Failed to retrieve weather data from Open-Meteo API.')
        }

# The __name__ == "__main__" block is for local testing and will not run in Lambda
if __name__ == "__main__":
    # For local testing, simulate a Lambda event and set environment variable
    os.environ['S3_BUCKET_NAME'] = "your-s3-bucket-name" # <<<--- CHANGE THIS FOR LOCAL TESTING

    test_event = {
        'latitude': 44.804,
        'longitude': 20.4651,
        'start_date': '2025-01-01',
        'end_date': '2025-01-31'
    }
    # Or for current date range:
    # test_event = {}

    print("--- Running local test ---")
    response = lambda_handler(test_event, {})
    print("\nLocal Test Response:")
    print(json.dumps(response, indent=2))
    print("--- Local test finished ---")

    # Clean up environment variable after local test
    del os.environ['S3_BUCKET_NAME']

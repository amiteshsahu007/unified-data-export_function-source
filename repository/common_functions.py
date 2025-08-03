"""
common_functions.py

This module contains common utility functions used across the cloud function template project.
It includes functions for handling time operations, logging, file compression and decompression,
CSV operations, and interactions with Google Cloud services such as BigQuery and Cloud Storage.

"""

from datetime import datetime, timedelta
import shutil
import time
import os
import gzip
import zipfile
import pyarrow.csv as pv
import logging
import traceback
from zoneinfo import ZoneInfo
from google.cloud import secretmanager
from google.cloud import bigquery
from dateutil import relativedelta
import repository.sql_queries as queries
import io
from pgpy import PGPKey, PGPMessage

import logging



def fetch_job_config_from_bq(job_name, file_name):
    logging.info("📄 Fetching the job config from BigQuery.")
    client = bigquery.Client()
    query = queries.job_config_query()
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter('job_name', 'STRING', job_name),
        bigquery.ScalarQueryParameter('file_name', 'STRING', file_name)
    ])
    result = client.query(query, job_config=job_config).result()
    row = list(result)
    if not row:
        raise ValueError(f"No job config found for job: {job_name}, file: {file_name}")
    return row[0]


def encrypt_file(file_encryption_key, file_path):
    try:
        # Load the public PGP key
        public_key, _ = PGPKey.from_blob(file_encryption_key)

        # Open the file in binary mode and create a PGP message
        with open(file_path, 'rb') as file_buffer:
            message = PGPMessage.new(file_buffer.read(), file=True)
        
        # Encrypt the message with the public key
        encrypted_message = public_key.encrypt(message)
        
        # Write the encrypted message to a new file
        encrypted_file_path = file_path + '.asc'
        with open(encrypted_file_path, 'wb') as f:
            f.write(str(encrypted_message).encode('utf-8'))
        logging.info("🔒 File successfully encrypted using PGP.")
        
        return encrypted_file_path
    
    except Exception as e:
        logging.error("❌ An error occurred during PGP encryption: {}".format(e))
        raise

# Function to fetch secret from Secret Manager
def get_google_secret(project_id, secret_name, version="latest"):
    client = secretmanager.SecretManagerServiceClient()
    try:
        secret_path = f"projects/{project_id}/secrets/{secret_name}/versions/{version}"
        response = client.access_secret_version(request={"name": secret_path})
        secret_value = response.payload.data.decode("UTF-8")
        if not secret_value:
            raise ValueError(f"{secret_name} must be set.")
        logging.info(f"🔑 Secret {secret_name} fetched successfully.")
        return secret_value
    except Exception as e:
        error_message = f"❌ Error occurred during Secret Manager access or validation: {e}\n{traceback.format_exc()}"
        logging.error(error_message)
        raise e

def write_arrow_table_to_csv(arrow_table, temp_file_name, delimiter, file_extension='csv', compression_type='gzip'):
    logging.info(f'📝 Writing Arrow table to {file_extension.upper()} format')
    start = time.time()

    base_file_name = f'{temp_file_name}.{file_extension}'

    with open(base_file_name, 'wb') as f:
        pv.write_csv(arrow_table, f, write_options=pv.WriteOptions(delimiter=delimiter))
    logging.info(f'📝 Arrow table written to {base_file_name}')

    # Step 2: Optional sanitization - read in binary mode, decode safely
    with open(base_file_name, 'r', encoding='utf-8') as file:
        data = file.read().replace('"', '')  ####---------- CHECKKK

    with open(base_file_name, 'w', encoding='utf-8') as file:
        file.write(data)

    if compression_type == 'gzip':
        gzip_file = f'{base_file_name}.gz'
        with open(base_file_name, 'rb') as f_in, gzip.open(gzip_file, 'wb') as f_out:
            shutil.copyfileobj(f_in, f_out)
        logging.info(f'📦 File compressed to {gzip_file}')
        return gzip_file

    elif compression_type == 'zip':
        zip_file = f'{base_file_name}.zip'
        with zipfile.ZipFile(zip_file, 'w', zipfile.ZIP_DEFLATED) as zipf:
            zipf.write(base_file_name, os.path.basename(base_file_name))
        logging.info(f'📦 File compressed to {zip_file}')
        return zip_file

    else:
        logging.info(f'➡️ No compression applied')
        return base_file_name


def get_time_difference(date_one,date_two):
    date_one = datetime.strptime(date_one,"%Y-%m-%d")
    date_two = datetime.strptime(date_two,"%Y-%m-%d")
    date_delta = relativedelta.relativedelta(date_one,date_two)
    return date_delta

def create_file_name(file_name,file_date_format,compression_type,file_date_offset=0,extension="csv"):
    #now = datetime.now(ZoneInfo("America/Chicago"))
    #timestamp = now.strftime('%Y%m%d%H%M') if scheduled_types == 'hourly' else now.strftime('%Y%m%d')
    timestamp = (datetime.now(ZoneInfo("America/Chicago")) - timedelta(days=int(file_date_offset))).strftime(file_date_format)
    
    if compression_type == 'gzip':
        return f"{file_name}_{timestamp}.{extension}.gz"
    elif compression_type == 'zip':
        return f"{file_name}_{timestamp}.{compression_type}"
    else:
        return f"{file_name}_{timestamp}.{extension}"
   
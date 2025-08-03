"""
This module defines the `start_job` function which orchestrates a data pipeline job. The job performs the following steps:
1. Extracts data from BigQuery.
2. Writes the extracted data to a CSV file.
3. Uploads the CSV file to an SFTP server.
4. Uploads the CSV file to a Google Cloud Storage (GCS) bucket.
5. Logs the job completion details.
Functions:
    start_job(request): Main function to start the data pipeline job. Handles extraction, transformation, and loading (ETL) processes, and logs the job status.
Modules Imported:
    os: Provides a way of using operating system dependent functionality.
    logging: Provides a way to configure logging.
    datetime: Supplies classes for manipulating dates and times.
    time: Provides various time-related functions.
    controller.source: Contains the function to extract data from BigQuery.
    repository.common_functions: Contains utility functions for secret management and file operations.
    controller.target: Contains functions to upload files to GCS, SFTP, and Pubsub Topics.
    repository.sql_queries: Contains functions to interact with BigQuery tables and log job completion details.
"""
import os
import logging
import requests
from datetime import datetime
import time
from controller.source import extract_from_bigquery
from repository.common_functions import get_google_secret, write_arrow_table_to_csv
from controller.target import upload_to_gcs, upload_to_sftp
from repository.sql_queries import *
from repository.common_functions import fetch_job_config_from_bq, create_file_name, encrypt_file


def start_job(request, job_name, file_name):
    status_code = 200
    job_start_time = time.time()

    try:
        project_id = os.environ.get('PROJECT_ID', 'hy-vee-data-int-dev')
        if not job_name:
            logging.error("❌ 'job' parameter is missing from the request payload")
            return "Job name is required", 400
        if not file_name:
            logging.error("❌ 'file_name' parameter is missing from the request payload.")
            return "File name is required", 400
        logging.info(f"🚀 Job '{job_name}' triggered with file_name '{file_name}'")
        job_config = fetch_job_config_from_bq(job_name, file_name)
        logging.info(f"📄 Fetched the job config from BigQuery")
    except Exception as e:
        logging.exception("❌ Failed to fetch job config")
        return "Error fetching job configuration", 500

    try:
        # Extract secrets
        sftp_username = get_google_secret(project_id, job_config.sftp_username_secret) if job_config.sftp_username_secret else None
        sftp_password = get_google_secret(project_id, job_config.sftp_pwd_secret) if job_config.sftp_pwd_secret else None
        sftp_private_key = get_google_secret(project_id, job_config.sftp_private_key_secret) if job_config.sftp_private_key_secret else None
        sftp_passphrase = get_google_secret(project_id, job_config.sftp_passphrase_secret) if job_config.sftp_passphrase_secret else None
        file_encryption_key = get_google_secret(project_id, job_config.file_encryption_secret) if job_config.file_encryption_secret else None
        logging.info("🔑 Secrets retrieved successfully")
    except Exception as e:
        logging.exception("❌ Failed to retrieve secrets from Secret Manager")
        return "Error fetching secrets", 500

    try:
        logging.info("Job parameters:")
        logging.info(f"Cadence: {job_config.cadence}")
        #logging.info(f"Query: {job_config.query}")
        logging.info(f"Delimiter: {job_config.delimiter}, Compression: {job_config.compression}")
        logging.info(f"GCS folder: {job_config.gcs_folder}")
        logging.info(f"SFTP path: {job_config.sftp_folder}, Host: {job_config.sftp_hostname}")
        # STEP 1: Extract from BigQuery
        arrow_table = extract_from_bigquery(project_id, job_config.query)
        logging.info(f"📥 Extracted {arrow_table.num_rows} rows from BigQuery")
    except Exception as e:
        logging.exception("❌ Error extracting data from BigQuery")
        return "Error extracting data from BigQuery", 500

    try:
        # STEP 2: Write Arrow table to CSV
        temp_file_name = job_config.file_name
        compressed_table_name = write_arrow_table_to_csv(
            arrow_table, temp_file_name, job_config.delimiter,
            job_config.file_format, job_config.compression
        )
        logging.info(f"📝 Wrote CSV file: {compressed_table_name}")
    except Exception as e:
        logging.exception("❌ Error writing Arrow table to CSV")
        return "Error writing Arrow table to CSV", 500

    try:
        # Generate final file name with date logic
        file_name = create_file_name(
            file_name=job_config.file_name,
            file_date_format=job_config.file_date_format,
            compression_type=job_config.compression,
            file_date_offset=job_config.file_date_offset,
            extension=job_config.file_format
        )
        destination_file = "/".join(part.strip("/") for part in [job_config.gcs_folder, file_name])
        sftp_path = "/".join(part.strip("/") for part in [job_config.sftp_folder, file_name])
        #sftp_path = os.path.join(job_config.sftp_folder, file_name)
        sftp_upload_file = compressed_table_name

        # STEP 3: Encrypt if key provided
        if file_encryption_key:
            sftp_upload_file = encrypt_file(file_encryption_key, compressed_table_name)
            sftp_path += ".asc"
            logging.info("🔒 File encrypted before SFTP upload")
    except Exception as e:
        logging.exception("❌ Error in file name generation or encryption")
        return "Error in file preparation", 500

    try:
        # STEP 4: Upload to GCS
        upload_to_gcs(compressed_table_name, destination_file, job_config.gcs_bucket, project_id)
        logging.info(f"☁️ Uploaded file to GCS: {destination_file}")
    except Exception as e:
        logging.exception("❌ Error uploading file to GCS")
        return "Error uploading to GCS", 500

    if job_config.sftp_hostname:
        try:
            logging.info(f"📡 Uploading to SFTP at {job_config.sftp_hostname}:{job_config.sftp_port}")
            upload_to_sftp(
                job_config.sftp_hostname, job_config.sftp_port, sftp_username, sftp_password,
                sftp_private_key, sftp_passphrase, sftp_upload_file, sftp_path
            )
            logging.info(f"✅ File uploaded to SFTP: {sftp_path}")
        except Exception as e:
            logging.exception("❌ Error uploading to SFTP")
            return "Error uploading to SFTP", 500
    else:
        logging.warning("⚠️ SFTP hostname not configured, skipping SFTP upload")

    try:
        completion_time = time.time() - job_start_time
        logging.info(f"✅ Job completed in {completion_time:.2f} seconds")
        insert_into_data_feed_log(job_name, file_name, job_config.cadence, "outbound", completion_time, arrow_table.num_rows)
    except Exception as e:
        logging.exception("❌ Error inserting job log")
        return "Job completed but failed to log", 500

    return "Job completed successfully", 200




    

# if __name__ == '__main__':
#     # This block allows you to run the job locally for testing purposes.
#     # To run locally:
#     # 1. Open a terminal.
#     # 2. Run: python src/controller/start_job.py
#     # 3. The result will be printed below.
#     class MockRequest:
#         def __init__(self, json_data):
#             self.json = json_data
    
#     # Provide test values for job and file_name
#     mock_request = MockRequest({
#         "job": "medallia-data-export",
#         "file_name": "hy-vee_retail_store_org_file"
#     })
    
#     # Call the function and print the result
#     result = start_job(mock_request)
#     logging.info("Result from local run:", result)
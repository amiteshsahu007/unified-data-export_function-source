"""
This module provides functions to upload/publish data to the end target system.
You can implement functions to upload data to various target systems such as SFTP, GCS Buckets, or Pubsub Topics.
"""
import io
import os
from google.cloud import storage
from io import BytesIO
import time
import pandas as pd
from zoneinfo import ZoneInfo
import paramiko

import logging


# # Configure logging
# logging.basicConfig(
#     level=logging.INFO,
#     format='%(asctime)s - %(levelname)s - %(message)s',
#     datefmt='%Y-%m-%d %H:%M:%S'
# )
     
def upload_to_sftp(hostname, port, username, password=None, key=None, passphrase=None, file_input=None, destination_path=None):
    #logging.info(f"Attempting SFTP connection to {hostname}:{port} with username: {username}")
    #logging.info(f"Destination path: {destination_path}")
    #logging.info(f"key: {key}")
    #logging.info(f"Passphrase: {passphrase}")
    pkey = None
    if key:
        try:
            pkey = paramiko.RSAKey.from_private_key(io.StringIO(key), password=passphrase)
            logging.info("🔐 Private key loaded successfully.")
        except Exception as key_error:
            logging.error(f"❌ Failed to load private key: {key_error}")
            return False

    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    logging.info(f"🔌 Connecting to SFTP:...")

    try:
        if pkey:
            client.connect(hostname=hostname, port=port, username=username, pkey=pkey)
        else:
            client.connect(hostname=hostname, port=port, username=username, password=password)


        logging.info("✅ Connected to SFTP successfully.")
        sftp = client.open_sftp()
        logging.info("📂 SFTP session opened")

        # Upload logic: path or file-like
        if isinstance(file_input, (str, os.PathLike)):
            logging.info(f"📤 Uploading file to SFTP path: {destination_path}")
            sftp.put(file_input, destination_path)
        else:
            logging.info(f"📤 Uploading in-memory file to SFTP path: {destination_path}")
            # file_input.seek(0, io.SEEK_END)
            # file_size = file_input.tell()
            # file_input.seek(0)
            # sftp.putfo(file_input, destination_path, file_size=file_size)
            file_input.seek(0)
            sftp.putfo(file_input, destination_path)

        logging.info("✅ File uploaded to SFTP successfully")
        sftp.close()
        return True

    except Exception as exc:
        raise RuntimeError(f"Upload to SFTP failed: {exc}") from exc

    finally:
        client.close()
        logging.info("🔒 SFTP connection closed")
        


           
def upload_to_gcs(file_path, blob_name, bucket_name, project_id):
    start = time.time()
    logging.info(f"➡️ Uploading to GCS: gs://{bucket_name}/{blob_name}")
    storage_client = storage.Client(project_id)
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(blob_name)
    blob.upload_from_filename(file_path) #, content_type=file_type)
    end = time.time()
    #logging.info(f'File uploaded to GCS in {end-start:.2f} seconds')
    logging.info(f"✅ Upload complete: gs://{bucket_name}/{blob_name} | Duration: {end - start:.2f}seconds")
    return "File uploaded to GCS"

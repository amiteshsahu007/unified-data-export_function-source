import logging
import time
from google.cloud import bigquery,bigquery_storage
from datetime import datetime
from repository.sql_queries import *

import logging


def extract_from_bigquery(project_id, query):
    bq_client = bigquery.Client(project=project_id)
    bqstorageclient = bigquery_storage.BigQueryReadClient()

    logging.info('📥 Extracting data from BigQuery')
    start = time.time()
    result = bq_client.query(query)
    arrow_table = result.to_arrow(bqstorage_client=bqstorageclient)
    end = time.time()
    logging.info(f'✅ Extracted data from BigQuery in {end-start:.2f} seconds')

    return arrow_table

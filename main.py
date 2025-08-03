import time
import logging
from controller.start_job import start_job
from google.cloud import logging as cloud_logging

# Setup GCP cloud logging
client = cloud_logging.Client()
client.setup_logging()

# Define a filter to add LOG_TAG to all log records
class JobNameFilter(logging.Filter):
    def __init__(self, job_name="DATA-FEED", file_name="UNKNOWN-FILE"):
        super().__init__()
        self.job_name = job_name
        self.file_name = file_name

    def filter(self, record):
        record.LOG_TAG = f"[{self.job_name} - {self.file_name}]"
        return True


# Formatter that expects LOG_TAG
class SafeFormatter(logging.Formatter):
    def format(self, record):
        if not hasattr(record, 'LOG_TAG'):
            record.LOG_TAG = '[NO-TAG]'
        return super().format(record)

#formatter = SafeFormatter('%(asctime)s %(LOG_TAG)s - %(levelname)s - %(name)s - %(message)s')
formatter = SafeFormatter('%(LOG_TAG)s - %(message)s')

# Stream handler with the custom formatter
handler = logging.StreamHandler()
handler.setFormatter(formatter)

# Setup root logger
root_logger = logging.getLogger()
root_logger.setLevel(logging.INFO)
root_logger.handlers.clear()
root_logger.addHandler(handler)

# Add a default filter to avoid "LOG_TAG not found" errors
default_filter = JobNameFilter()  # Will be replaced later
root_logger.addFilter(default_filter)

# Configure Paramiko logger
paramiko_logger = logging.getLogger("paramiko")
paramiko_logger.setLevel(logging.INFO)
paramiko_logger.propagate = True  # Let it go to root logger

def main(request):
    # Extract job and file name
    job_name = request.json.get("job", "UNKNOWN-JOB")
    file_name = request.json.get("file_name", "UNKNOWN-FILE")

    # Replace the default filter with the actual job filter
    root_logger.removeFilter(default_filter)
    root_logger.addFilter(JobNameFilter(job_name, file_name))

    # Use root logger for all logs
    logging.info("🚀 Application started...")

    start = time.time()

    try:
        # Pass job_name and file_name if needed
        response_msg, status_code = start_job(request, job_name, file_name)
        elapsed_time = time.time() - start
        logging.info(f"✅ Job completed in {elapsed_time:.2f} seconds")
        return response_msg, status_code
    except Exception as exc:
        logging.error("❌ Application Failed: %s", str(exc), exc_info=True)
        return "Internal Server Error", 500


# #Uncomment the below code to test the function locally (Needs to be commented out before deploying)
# if __name__ == '__main__':
#     # Mock request object
#     class MockRequest:
#         def __init__(self, json_data):
#             self.json = json_data

#     # Your request might contain more data, such as date offset. Update the json_data accordingly
#     mock_request = MockRequest({"job": "job_name", "query": "query_name", "cadence": "cadence_name"})
#     main(mock_request)
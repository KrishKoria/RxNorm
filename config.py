import os
import logging
import watchtower
import boto3
from dotenv import load_dotenv

# Load the .env file immediately
load_dotenv()


class Config:
    API_KEY = os.environ.get("UMLS_API_KEY")
    STORAGE_PROVIDER = os.environ.get("STORAGE_PROVIDER", "s3").lower()

    # S3 Settings
    S3_BUCKET = os.environ.get("S3_RAW_BUCKET", "default-bronze-bucket")
    S3_PREFIX = os.environ.get("S3_RAW_PREFIX", "rxnorm/raw/")

    # AWS Region (Required by CloudWatch)
    AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")

    # Local Directories
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    TEMP_DIR = os.path.join(BASE_DIR, "workspace_temp")
    LOG_DIR = os.path.join(BASE_DIR, "logs")
    LOCAL_STORAGE_DIR = os.environ.get(
        "LOCAL_STORAGE_DIR", os.path.join(BASE_DIR, "bronze_layer"))

    # Endpoints
    NLM_BASE_URL = "https://www.nlm.nih.gov/research/umls/rxnorm/docs/rxnormfiles.html"
    UTS_DOWNLOAD_API = "https://uts-ws.nlm.nih.gov/download"

    @classmethod
    def setup(cls):
        if not cls.API_KEY:
            raise ValueError(
                "CRITICAL: UMLS_API_KEY environment variable is not set.")
        os.makedirs(cls.TEMP_DIR, exist_ok=True)
        os.makedirs(cls.LOG_DIR, exist_ok=True)


def get_logger(name):
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)

    if not logger.handlers:
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s')

        # 1. Console Output
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)

        # 2. Local Disk Output (Persistent locally)
        os.makedirs(Config.LOG_DIR, exist_ok=True)
        file_handler = logging.FileHandler(
            os.path.join(Config.LOG_DIR, 'pipeline.log'))
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

        # 3. CloudWatch Output (Only active when pushing to S3)
        if Config.STORAGE_PROVIDER == 's3':
            try:
                boto3_client = boto3.client(
                    'logs', region_name=Config.AWS_REGION)
                cw_handler = watchtower.CloudWatchLogHandler(
                    boto3_client=boto3_client,
                    log_group_name="RxNorm-Pipeline",
                    stream_name=f"{name}-Execution-Stream"
                )
                cw_handler.setFormatter(formatter)
                logger.addHandler(cw_handler)
            except Exception as e:
                logger.warning(
                    f"Could not connect to CloudWatch. Ensure IAM permissions are set. Error: {e}")

    return logger

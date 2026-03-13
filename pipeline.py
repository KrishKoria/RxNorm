import os
import re
import json
import hashlib
import zipfile
from datetime import datetime
from tqdm import tqdm
from config import Config, get_logger
import requests
logger = get_logger("Pipeline")


class IngestionPipeline:
    """
    Handles Phase 1 of the RxNorm Ingestion & Standardization Exercise[cite: 1, 2].

    Project Scope Handled Here:
    - Identify the latest RxNorm release from the NLM page[cite: 5, 6].
    - Download the latest RxNorm ZIP directly into target storage using API key[cite: 7, 8].
    - Generate a download log containing filename, version, timestamp, size, checksum, and destination[cite: 9, 10, 11, 12, 13, 14, 15, 16].
    - Extract only the .RRF files from the rrf/ folder[cite: 17, 18].
    """

    def __init__(self, web_client, storage):
        self.web_client = web_client
        self.storage = storage

    @staticmethod
    def _generate_checksum(file_path: str) -> str:
        sha256 = hashlib.sha256()
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                sha256.update(chunk)
        return sha256.hexdigest()

    def _trigger_databricks_job(self, version_month=None):
        """Fires a webhook to Azure to start the PySpark processing."""
        db_host = os.environ.get("DATABRICKS_HOST")
        db_token = os.environ.get("DATABRICKS_TOKEN")
        job_id = os.environ.get("DATABRICKS_JOB_ID")

        if not all([db_host, db_token, job_id]):
            logger.warning(
                "Databricks credentials missing. Skipping Databricks trigger.")
            return

        url = f"{db_host}/api/2.1/jobs/run-now"
        headers = {
            "Authorization": f"Bearer {db_token}",
            "Content-Type": "application/json"
        }
        data = {
            "job_id": int(job_id),
            "notebook_params": {
                "version_month": version_month  # e.g., "20260305"
            }
        }

        logger.info(f"Triggering Azure Databricks Job ID: {job_id}...")
        try:
            response = requests.post(url, headers=headers, json=data)
            response.raise_for_status()
            run_info = response.json()
            logger.info(
                f"✅ Databricks Job Triggered Successfully! Run ID: {run_info.get('run_id')}")
        except requests.exceptions.RequestException as e:
            logger.error(f"❌ Failed to trigger Databricks job: {e}")

    def run(self):
        logger.info(f"Starting Pipeline (Target: {Config.STORAGE_PROVIDER})")
        local_zip_path = None

        try:
            # Task: Identify and Download
            latest_url = self.web_client.get_latest_release_url()
            filename = latest_url.split('/')[-1]
            version_match = re.search(r'RxNorm_full_(\d{8})\.zip', filename)
            version_month = version_match.group(
                1) if version_match else "unknown"

            local_zip_path = os.path.join(Config.TEMP_DIR, filename)
            self.web_client.download_file(latest_url, local_zip_path)

            # Task: Extract strictly .RRF files
            logger.info("Extracting .RRF files from archive...")
            uploaded_files = []
            dest_prefix = f"{Config.S3_PREFIX}{version_month}/" if Config.STORAGE_PROVIDER == 's3' else f"rxnorm/raw/{version_month}/"

            with zipfile.ZipFile(local_zip_path, 'r') as zip_ref:
                # Filter for correct files
                target_files = [f for f in zip_ref.infolist() if f.filename.startswith(
                    'rrf/') and f.filename.upper().endswith('.RRF')]

                # Observability: Extraction progress bar
                for file_info in tqdm(target_files, desc="Uploading RRFs"):
                    extracted_path = zip_ref.extract(
                        file_info, Config.TEMP_DIR)
                    dest_key = f"{dest_prefix}{os.path.basename(file_info.filename)}"

                    uri = self.storage.upload_file(extracted_path, dest_key)
                    uploaded_files.append(uri)
                    os.remove(extracted_path)

            # Task: Generate persistent download log (Manifest)
            logger.info("Generating manifest log...")
            log_data = {
                "downloaded_filename": filename,
                "version_month": version_month,
                "download_timestamp": datetime.utcnow().isoformat(),
                "file_size_bytes": os.path.getsize(local_zip_path),
                "checksum_sha256": self._generate_checksum(local_zip_path),
                "destination_path": dest_prefix,
                "uploaded_rrf_files": uploaded_files
            }

            # Save strictly to persistent LOG_DIR, not TEMP_DIR
            logger.info(f"MANIFEST_DATA: {json.dumps(log_data)}")
            manifest_filename = f"manifest_{version_month}.json"
            local_manifest_path = os.path.join(
                Config.LOG_DIR, manifest_filename)

            with open(local_manifest_path, 'w') as f:
                json.dump(log_data, f, indent=4)

            # Upload a copy to storage as well
            self.storage.upload_file(
                local_manifest_path, f"{dest_prefix}{manifest_filename}")
            self._trigger_databricks_job(version_month=version_month)
            logger.info(
                f"Pipeline complete. Manifest saved locally at: {local_manifest_path}")

        except Exception as e:
            logger.exception("Pipeline failed during execution.")
            raise
        finally:
            # Cleanup only the massive temp ZIP file. Logs remain untouched.
            logger.info("Cleaning up workspace...")
            if local_zip_path and os.path.exists(local_zip_path):
                os.remove(local_zip_path)

import os
import shutil
import boto3
from abc import ABC, abstractmethod
from botocore.exceptions import ClientError
from config import get_logger

logger = get_logger("Storage")


class StorageBackend(ABC):
    _registry = {}

    def __init_subclass__(cls, provider_name=None, **kwargs):
        super().__init_subclass__(**kwargs)
        if provider_name:
            cls._registry[provider_name] = cls

    @abstractmethod
    def upload_file(self, local_path: str, destination_path: str) -> str:
        pass


class S3Storage(StorageBackend, provider_name="s3"):
    def __init__(self, config):
        self.bucket = config.S3_BUCKET
        self.client = boto3.client('s3')

    def upload_file(self, local_path: str, destination_path: str) -> str:
        try:
            self.client.upload_file(local_path, self.bucket, destination_path)
            return f"s3://{self.bucket}/{destination_path}"
        except ClientError as e:
            logger.error(f"S3 Upload failed: {e}")
            raise


class LocalStorage(StorageBackend, provider_name="local"):
    def __init__(self, config):
        self.base_dir = config.LOCAL_STORAGE_DIR

    def upload_file(self, local_path: str, destination_path: str) -> str:
        full_dest = os.path.join(self.base_dir, destination_path)
        os.makedirs(os.path.dirname(full_dest), exist_ok=True)
        shutil.copy2(local_path, full_dest)
        return f"file://{full_dest}"


class StorageFactory:
    @staticmethod
    def get_storage(config) -> StorageBackend:
        provider = config.STORAGE_PROVIDER
        storage_class = StorageBackend._registry.get(provider)
        if not storage_class:
            raise ValueError(f"Unsupported storage: '{provider}'")
        return storage_class(config)

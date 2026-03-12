from config import Config
from storage import StorageFactory
from client import RxNormWebClient
from pipeline import IngestionPipeline
from dotenv import load_dotenv
load_dotenv()


def main():
    # 1. Setup environment and directories
    Config.setup()

    # 2. Instantiate dependencies
    storage_backend = StorageFactory.get_storage(Config)
    web_client = RxNormWebClient(Config.API_KEY)

    # 3. Run orchestrator
    pipeline = IngestionPipeline(web_client, storage_backend)
    pipeline.run()


if __name__ == "__main__":
    # Ensure tqdm is installed before running: pip install requests beautifulsoup4 boto3 tqdm
    main()

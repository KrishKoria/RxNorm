import requests
from bs4 import BeautifulSoup
from tqdm import tqdm
from config import Config, get_logger

logger = get_logger("RxNormClient")


class RxNormWebClient:
    def __init__(self, api_key: str):
        self.api_key = api_key
        self.session = requests.Session()

    def get_latest_release_url(self) -> str:
        logger.info(f"Scraping NLM release page: {Config.NLM_BASE_URL}")
        response = self.session.get(Config.NLM_BASE_URL, timeout=10)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, 'html.parser')

        for a_tag in soup.find_all('a', href=True):
            href = a_tag['href']
            if 'RxNorm_full_' in href and href.endswith('.zip'):
                url = href if href.startswith(
                    'http') else f"https://download.nlm.nih.gov{href}"
                logger.info(f"Found latest release: {url}")
                return url
        raise ValueError("No valid RxNorm release ZIP found.")

    def download_file(self, target_url: str, dest_path: str) -> None:
        logger.info(f"Initiating direct API download to {dest_path}")
        auth_url = f"{Config.UTS_DOWNLOAD_API}?url={target_url}&apiKey={self.api_key}"

        with self.session.get(auth_url, stream=True, timeout=30) as r:
            r.raise_for_status()
            total_size = int(r.headers.get('content-length', 0))

            # Observability: Real-time download progress bar
            with open(dest_path, 'wb') as f, tqdm(
                desc="Downloading ZIP",
                total=total_size,
                unit='iB',
                unit_scale=True,
                unit_divisor=1024,
            ) as bar:
                for chunk in r.iter_content(chunk_size=8192):
                    size = f.write(chunk)
                    bar.update(size)
        logger.info("Download completed.")

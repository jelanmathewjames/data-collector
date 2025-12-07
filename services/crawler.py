import httpx
import random
import asyncio
import multiprocessing
from typing import Dict
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser
    
class Crawler:
    """
    Crawler class to fetch and process URLs from a given domain.
    """
    def __init__(
            self, 
            global_data_store: Dict[str, Dict[str, multiprocessing.Queue]],
            visited_urls: Dict[str, bool],
            domain: str,
            http_headers: dict,
            max_redirects: int = 5,
            timeout: float = 30.0,
            sleep_interval: list[float] = [1.0, 10.0],
    ):
        """
        Initialize the Crawler with configuration parameters.
        
        :param global_data_store: Shared data store across processes
        :param visited_urls: Shared visited URLs across processes
        :param domain: Domain to crawl
        :param http_headers: HTTP headers to use for requests
        :param max_redirects: Maximum number of redirects to follow
        :param timeout: Timeout for HTTP requests
        :param sleep_interval: Sleep interval between requests to avoid rate limiting
        """
        self.global_data_store = global_data_store
        self.visited_urls = visited_urls
        self.http_headers = http_headers
        self.max_redirects = max_redirects
        self.timeout = timeout
        self.sleep_interval = sleep_interval
        self.domain = domain
        self.robots_parsers = asyncio.run(self.load_robots_txt(f"https://{domain}"))


    async def load_robots_txt(self, base_url: str) -> RobotFileParser | None:
        """
        Load and parse the robots.txt file for the given base URL.

        :param base_url: str: Base URL of the domain

        :return: RobotFileParser | None
        """
        robots_url = f"{base_url}/robots.txt"
        try:
            async with httpx.AsyncClient(
                headers=self.http_headers,
                timeout=self.timeout,
            ) as client:
                response = await client.get(robots_url)
                if response.status_code != 200:
                    return None
                rp = RobotFileParser()
                rp.parse(response.text.splitlines())
                return rp
        except Exception as e:
            print(f"[CRAWLER] Failed to load robots.txt from {robots_url}: {e}")
            return None
        
        
    async def sanitize_url(self, url: str) -> tuple[bool, str | None]:
        """
        Sanitize and validate the given URL before crawling.
        based on robots.txt.
        
        :param url: crawl URL string

        :return: tuple[bool, str | None]: (is_valid, reason_if_invalid)
        """

        # Check robots.txt rules
        if self.robots_parsers is not None and not self.robots_parsers.can_fetch("*", url):
            return False, "Blocked by robots.txt"
        self.visited_urls[url] = True
        return True, None
    

    async def fetch_data(self, url: str) -> tuple[str, int]:
        """
        Fetch data from the given URL using HTTP GET request.

        :param url: URL to fetch data from

        :return: tuple[str, int]: Response content and status code
        """
        while True:
            retry = 0
            try:
                async with httpx.AsyncClient(
                    headers=self.http_headers,
                    follow_redirects=self.max_redirects > 0,
                    max_redirects=self.max_redirects,
                    timeout=self.timeout,
                ) as client:
                    response = await client.get(url)
                    return response.text, response.status_code
            except (httpx.ReadTimeout, httpx.ConnectTimeout):
                retry += 1
                if retry >= 3:
                    break
            
    

    async def crawl(self):
        """
        Main crawling loop:
        - fetch URLs from the queue
        - sanitize them
        - fetch their content.

        """
        while True:
            # Execute function in a separate thread to avoid blocking
            loop = asyncio.get_event_loop()
            url = await loop.run_in_executor(
                None,
                self.global_data_store[self.domain]["url_queue"].get
            )

            status, reason = await self.sanitize_url(url)
            if status is False:
                print(f"[CRAWLER] Skipping: {url} Reason: {reason}")
                continue
            # Sleep randomly within the specified interval to avoid rate limiting
            await asyncio.sleep(random.uniform(*self.sleep_interval))
            content, status_code = await self.fetch_data(url)
            if status_code == 200:
                print(f"[CRAWLER] Fetched: {url}")
                self.global_data_store[self.domain]["data_queue"].put((url, content))
            else:
                print(f"[CRAWLER] Failed to fetch {url}: Status code {status_code}")
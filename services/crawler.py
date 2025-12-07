import httpx
import random
import asyncio
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser
    
class Crawler:

    def __init__(
            self, 
            global_data_store,
            visited_urls,
            domain: str,
            seed_urls: list[str],
            http_headers: dict,
            max_redirects: int = 5,
            max_url_length: int = 2048,
            timeout: float = 30.0,
            sleep_interval: list[float] = [1.0, 10.0],
    ):
        self.global_data_store = global_data_store
        self.visited_urls = visited_urls
        self.http_headers = http_headers
        self.max_redirects = max_redirects
        self.timeout = timeout
        self.sleep_interval = sleep_interval
        self.max_url_length = max_url_length
        self.domain = domain
        self.robots_parsers = asyncio.run(self.load_robots_txt(f"https://{domain}"))
        for url in seed_urls:
            url_parse_obj = urlparse(url)
            self.global_data_store[domain]["url_queue"].put(url)


    async def load_robots_txt(self, base_url: str) -> RobotFileParser | None:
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
            print(f"Failed to load robots.txt from {robots_url}: {e}")
            return None
        
        
    async def sanitize_url(self, url: str) -> tuple[bool, str | None]:
        url_parse_obj = urlparse(url)
        domain = url_parse_obj.netloc
        if domain != self.domain:
            if domain in self.global_data_store:
                self.global_data_store[domain]["url_queue"].put(url)
            return False, f"Domain mismatch added to its correct queue {self.domain} vs {domain}"
        
        if self.robots_parsers is not None and not self.robots_parsers.can_fetch("*", url):
            return False, "Blocked by robots.txt"
        if len(url) > self.max_url_length:
            return False, "URL too long"
        if url in self.visited_urls:
            return False, "URL already visited"
        self.visited_urls[url] = True
        return True, None
    

    async def fetch_data(self, url: str) -> tuple[str, int]:
        async with httpx.AsyncClient(
            headers=self.http_headers,
            follow_redirects=self.max_redirects > 0,
            max_redirects=self.max_redirects,
            timeout=self.timeout,
        ) as client:
            response = await client.get(url)
            return response.text, response.status_code
    

    async def crawl(self):
        while True:
            loop = asyncio.get_event_loop()
            url = await loop.run_in_executor(
                None,
                self.global_data_store[self.domain]["url_queue"].get
            )
            status, reason = await self.sanitize_url(url)
            if status is False:
                print(f"Skipping: {url} Reason: {reason}")
                continue
            await asyncio.sleep(random.uniform(*self.sleep_interval))
            content, status_code = await self.fetch_data(url)
            if status_code == 200:
                self.global_data_store[self.domain]["data_queue"].put((url, content))
            else:
                print(f"Failed to fetch {url}: Status code {status_code}")
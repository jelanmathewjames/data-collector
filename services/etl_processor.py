import os
import json
import csv
import asyncio
import multiprocessing
from functools import partial
from typing import Dict, List
from io import StringIO
from urllib.parse import urljoin, urlparse

import aiofiles
from bs4 import BeautifulSoup
from groq import Groq, RateLimitError

from config import GROQ_API_KEY, NUM_GROQ_KEYS, DATA_PATH


class ETLProcessor:
    """
    ETLProcessor class to extract, transform, and load data from crawled web pages.
    """

    def __init__(
            self,
            global_data_store: Dict[str, Dict[str, multiprocessing.Queue]],
            visited_urls: Dict[str, bool],
            domain: str,
            data_header_keys: list[str],
            prompt: str,
            file_type: str,
            max_url_length: int = 2048
        ):
        """
        Initialize the ETLProcessor with configuration parameters.
        
        :param global_data_store: Shared data store across processes
        :param visited_urls: Shared visited URLs across processes
        :param domain: Domain to process
        :param data_header_keys: Data points for structured output
        :param prompt: Prompt template for GROQ API
        :param file_type: Output file type (e.g., data/csv, data/json)
        :param max_url_length: Maximum permissible length of a URL
        """
        self.global_data_store = global_data_store
        self.visited_urls = visited_urls
        self.domain = domain
        self.data_header_keys = data_header_keys
        self.prompt = prompt
        self.file_type = file_type
        self.max_url_length = max_url_length

    async def extract(self, url: str, content: str) -> tuple[set, str]:
        """
        Extract URLs and cleaned text content from the HTML Using Beautiful Soup.

        :param url: Source URL string
        :param content: HTML content string
    
        :return: tuple[set, str] : (set of extracted URLs, cleaned text content)
        """
        urls = set()
        soup = BeautifulSoup(content, "html.parser")
        text = soup.get_text(separator="\n")
        cleaned_text = " ".join(line.strip() for line in text.splitlines() if line.strip())
        for tag in soup.find_all("a", href=True):
            href = tag["href"]
            if href.startswith("#") or "javascript:" in href.lower():
                continue
            full_url = urljoin(url, href)
            urls.add(full_url)
        return urls, cleaned_text
    
    async def transform(self, cleaned_content: str):
        """
        Transform cleaned content into structured data using GROQ API.

        :param cleaned_content: Cleaned text content string

        :return: Structured data as list of dictionaries
        """
        inferred_data = await infer_product_data(self.prompt, cleaned_content)
        return inferred_data

    async def load(self, transformed_content: str):
        """
        Load transformed content into a file. 
        - Based on the file_type, it writes to CSV or JSON file.

        :param transformed_content: Structured data as list of dictionaries
        :param url: Source URL string
        """

        # Determine file path based on domain and file type
        file_path = f"{DATA_PATH}/{self.domain.replace('.', '_')}_data.{self.file_type.split('/')[-1]}"
    
        if self.file_type == "data/csv":
            # Check if file exists to decide whether to write header
            file_exists = await asyncio.to_thread(os.path.exists, file_path)
            write_header = True
            if file_exists:
                async with aiofiles.open(file_path, mode="rb") as f:
                    if await f.seek(0, os.SEEK_END) > 0:
                        write_header = False

            output = StringIO()
            writer = csv.DictWriter(output, fieldnames=self.data_header_keys)
            if write_header:
                writer.writeheader() 
            for item in transformed_content:
                writer.writerow(item)
                
            csv_data = output.getvalue()
            output.close()
            
            async with aiofiles.open(file_path, mode="a", encoding="utf-8") as f:
                await f.write(csv_data)
                
        elif self.file_type == "data/json":
            json_lines = ""
            for item in transformed_content:
                json_lines += json.dumps(item) + "\n"
            async with aiofiles.open(file_path, mode="a", encoding="utf-8") as f:
                await f.write(json_lines)

    async def sanitize_url(self, url: str) -> tuple[bool, str | None]:
        """
        Sanitize and validate the given URL before adding to queue.
        based on domain, length, and visited status.
        
        :param url: crawl URL string

        :return: tuple[bool, str | None]: (is_valid, reason_if_invalid)
        """

        # Check URL length and visited status
        if len(url) > self.max_url_length:
            return False, "URL too long"
        if url in self.visited_urls:
            return False, "URL already visited"
        
        url_parse_obj = urlparse(url)
        domain = url_parse_obj.netloc
        # Check if the URL belongs to the target domain
        # If not, add it to the correct domain's queue
        if domain != self.domain:
            if domain in self.global_data_store:
                self.global_data_store[domain]["url_queue"].put(url)
            return False, f"Domain mismatch added to its correct queue {self.domain} vs {domain}"
        return True, None
    
    async def process(self):
        """
        Main ETL processing loop:
        - fetch data from the queue
        - extract URLs and cleaned content
        - transform content
        - load transformed data.
        """
        while True:

            # Execute function in a separate thread to avoid blocking
            event_loop = asyncio.get_event_loop()
            url, content = await event_loop.run_in_executor(
                None,
                self.global_data_store[self.domain]["data_queue"].get
            )
            next_urls, cleaned_content = await self.extract(url, content)
            for n_url in next_urls:
                status, reason = await self.sanitize_url(n_url)
                if status is False:
                    continue
                self.global_data_store[self.domain]["url_queue"].put(n_url)
            print("[ETL] Updated queue with new URLs from ETLProcessor." 
                  f" Newly added {len(next_urls)} URLs."
                  f" Total {self.global_data_store[self.domain]['url_queue'].qsize()} URLs.")
            transformed_content = await self.transform(cleaned_content)
            if transformed_content:
                print(f"[ETL] Newly extracted {len(transformed_content)} items from {url}.")
                await self.load(transformed_content)


"""LLM Inference using GROQ API with key rotation on rate limits."""

# GROQ API client setup with key rotation to handle rate limits.
limit = NUM_GROQ_KEYS
current_key_index = 0
client = Groq(api_key=GROQ_API_KEY[current_key_index])


async def infer_product_data(prompt: str, content: str) -> List[Dict]:
    """
    Docstring for infer_product_data
    
    :param prompt: LLM system prompt
    :param content: Content to infer from

    :return: List[Dict]: Inferred structured data
    """
    global current_key_index, client
    try:
        # Use a partial function to bind the keyword arguments for the blocking call
        # Executor never takes keyword arguments, so we use a partial function
        blocking_function_call = partial(
            client.chat.completions.create,
            **{
                "model": "llama-3.1-8b-instant",
                "messages": [
                    {"role": "system", "content": prompt},
                    {"role": "user", "content": content}
                ],
                "temperature": 0.2,
                "top_p": 0.9,
                "stream": False,
                "stop": None
            }
        )
        # Run the blocking function in an executor to avoid blocking the event loop
        loop = asyncio.get_event_loop()
        completion = await loop.run_in_executor(
            None,
            blocking_function_call,
            
        )
        return json.loads( 
            extract_json_from_markdown(completion.choices[0].message.content)
        )
    
    except RateLimitError:
        #Rotate to the next API key on rate limit error
        print("[ETL] Rate limit exceeded. Retrying after a short delay...")
        await asyncio.sleep(2)
        current_key_index = (current_key_index + 1) % limit
        client = Groq(api_key=GROQ_API_KEY[current_key_index])
        return await infer_product_data(prompt, content)
    
    except Exception as e:
        print(f"[ETL] Error during inference: {e}")
        return []

def extract_json_from_markdown(text: str) -> tuple[str, bool]:
    """
    Extracts a JSON string enclosed in ```json ... ``` markdown fences.
    
    Args:
        text: The full string output from the LLM.
        
    Returns:
        The clean JSON string.
    """

    start_marker = "```json"
    end_marker = "```"
    if start_marker in text:
        try:
            start_index = text.find(start_marker) + len(start_marker)
            end_index = text.find(end_marker, start_index)
            json_string = text[start_index:end_index].strip()

            # Basic validation to ensure JSON string is well-formed
            # Based on LLM context some outputs may be truncated and malformed.
            # This can be enhanced with:
            # - more robust JSON validation if needed
            # - logging malformed outputs for further analysis
            # - attempt inferring on left over fragments
            if json_string[-1] != "]" or json_string.count("{") > json_string.count("}"):
                find_last_opening = json_string.rfind("{")
                json_string = json_string[:find_last_opening]
                find_last_comma = json_string.rfind(",")
                json_string = json_string[:find_last_comma] + "]"

            return json_string
        except Exception as e:
            print(f"[ETL] Error extracting JSON from markdown: {e}")
            return "[]"
    print("[ETL] No JSON markdown fences found.")
    return "[]"
        
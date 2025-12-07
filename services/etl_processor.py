import os
import json
import csv
import asyncio
from io import StringIO
from urllib.parse import urljoin

import aiofiles
from bs4 import BeautifulSoup
from groq import Groq

from config import GROQ_API_KEY


class ETLProcessor:

    def __init__(
            self,
            global_data_store,
            domain: str,
            data_header_keys: list[str],
            prompt: str,
            file_type: str
        ):
        self.global_data_store = global_data_store
        self.domain = domain
        self.data_header_keys = data_header_keys
        self.prompt = prompt
        self.file_type = file_type

    async def extract(self, url: str, content: str) -> tuple[set, str]:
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
        inferred_data = await infer_product_data(self.prompt, cleaned_content)
        return inferred_data

    async def load(self, transformed_content: str, url: str):
        file_path = f"data/{self.domain.replace('.', '_')}_data.{self.file_type.split('/')[-1]}"
    
        if self.file_type == "data/csv":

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
    
    async def process(self):
        while True:
            event_loop = asyncio.get_event_loop()
            url, content = await event_loop.run_in_executor(
                None,
                self.global_data_store[self.domain]["data_queue"].get
            )
            next_urls, cleaned_content = await self.extract(url, content)
            for url in next_urls:
                self.global_data_store[self.domain]["url_queue"].put(url)
            transformed_content = await self.transform(cleaned_content)
            if transformed_content:
                await self.load(transformed_content, url)

client = Groq(api_key=GROQ_API_KEY)

async def infer_product_data(prompt: str, content: str) -> str:
    completion = client.chat.completions.create(
        model="llama-3.1-8b-instant",
        messages=[
            { "role": "system", "content": prompt },
            { "role": "user", "content": content }
        ],
        temperature=0.2,
        top_p=0.9,
        stream=False,
        stop=None
    )
    return json.loads( 
        extract_json_from_markdown(completion.choices[0].message.content)
    )

def extract_json_from_markdown(text: str) -> tuple[str, bool]:
    """
    Extracts a JSON string enclosed in ```json ... ``` markdown fences.
    
    Args:
        text: The full string output from the LLM.
        
    Returns:
        The clean JSON string, or an empty string if not found.
    """

    start_marker = "```json"
    end_marker = "```"
    if start_marker in text:
        try:
            start_index = text.find(start_marker) + len(start_marker)
            end_index = text.find(end_marker, start_index)
            json_string = text[start_index:end_index].strip()
            if json_string[-1] != "]" or json_string.count("{") > json_string.count("}"):
                find_last_opening = json_string.rfind("{")
                json_string = json_string[:find_last_opening]
                find_last_comma = json_string.rfind(",")
                json_string = json_string[:find_last_comma] + "]"
            return json_string
        except Exception as e:
            return "[]"
    return "[]"
        
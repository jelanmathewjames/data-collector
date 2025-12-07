import os
import json
import asyncio
import multiprocessing
from typing import Dict

from config import STATE_PATH

def run_loop_in_process(crawler, etl_processor):
    """
    Run an event loop in a separate process to handle crawling and ETL processing.

    :param crawler: Instance of Crawler
    :param etl_processor: Instance of ETLProcessor
    """
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    loop.create_task(crawler.crawl())
    loop.create_task(etl_processor.process())

    try:
        loop.run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        loop.close()

def save_global_data_store(
        global_data_store: Dict[str, Dict[str, multiprocessing.Queue]], 
        file_path: str
    ):
    """
    Save the global data store to a JSON file.
    
    :param global_data_store
    :param file_path
    """
    serializable_data = {}
    for domain, queues in global_data_store.items():
        url_queue = []
        data_queue = []
        while not queues["url_queue"].empty():
            url_queue.append(queues["url_queue"].get())
        while not queues["data_queue"].empty():
            data_queue.append(queues["data_queue"].get())
        serializable_data[domain] = {
            "url_queue": url_queue,
            "data_queue": data_queue
        }
    with open(file_path, 'w', encoding='utf-8') as f:
        json.dump(serializable_data, f, ensure_ascii=False, indent=4)

def save_visited_urls(visited_urls: Dict[str, bool], file_path: str):
    """
    Save the visited URLs to a JSON file.
    
    :param visited_urls
    :param file_path
    """
    with open(file_path, 'w', encoding='utf-8') as f:
        json.dump(dict(visited_urls), f, ensure_ascii=False, indent=4)

def signal_handler(
        signum, 
        frame, 
        processes, 
        global_data_store: Dict[str, Dict[str, multiprocessing.Queue]],
        visited_urls: Dict[str, bool]
    ):
    """
    Handle termination signals to:
    - save the current state of global data store and visited URLs
    - gracefully shut down all worker processes.
    
    :param signum
    :param frame
    """
    print("\nTermination signal received. Shutting down worker processes...")
    
    save_global_data_store(global_data_store, f"{STATE_PATH}/global_data_store_backup.json")
    save_visited_urls(visited_urls, f"{STATE_PATH}/visited_urls_backup.json")

    for p in processes:
        if p.is_alive():
            p.terminate()


def load_state_from_file(
        mp_manager, 
        global_data_store: Dict[str, Dict[str, multiprocessing.Queue]],
        visited_urls: Dict[str, bool]
    ) -> tuple[Dict[str, Dict[str, multiprocessing.Queue]], Dict[str, bool]]:
    """
    Load the state of global data store and visited URLs from JSON files if they exist.

    :param mp_manager: Multiprocessing manager
    :param visited_urls: Multiprocessing dict for visited URLs
    :param global_data_store: Multiprocessing dict for global data store
    :return: Tuple of (global_data_store, visited_urls)
    """
    if (
        os.path.exists(f"{STATE_PATH}/global_data_store_backup.json") and
        os.stat(f"{STATE_PATH}/global_data_store_backup.json").st_size != 0
    ):
        with open(f"{STATE_PATH}/global_data_store_backup.json", 'r', encoding='utf-8') as f:
            loaded_data = json.load(f)
            for domain, queues in loaded_data.items():
                url_queue = mp_manager.Queue()
                data_queue = mp_manager.Queue()
                for url in queues.get("url_queue", []):
                    url_queue.put(url)
                for item in queues.get("data_queue", []):
                    data_queue.put(item)
                global_data_store[domain] = {
                    "url_queue": url_queue,
                    "data_queue": data_queue
            }
            print("Loaded global data store from backup.")
    if (
        os.path.exists(f"{STATE_PATH}/visited_urls_backup.json") and
        os.stat(f"{STATE_PATH}/visited_urls_backup.json").st_size != 0
    ):
        with open(f"{STATE_PATH}/visited_urls_backup.json", 'r', encoding='utf-8') as f:
            loaded_visited = json.load(f)
            for url, status in loaded_visited.items():
                visited_urls[url] = status
            print("Loaded visited URLs from backup.")
    return global_data_store, visited_urls

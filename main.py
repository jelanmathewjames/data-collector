import os
import signal
import multiprocessing

from config import common_headers, configs, DATA_PATH, STATE_PATH
from services.crawler import Crawler
from services.etl_processor import ETLProcessor
from utils import  run_loop_in_process, load_state_from_file, signal_handler
            

def main():
    """
    Main function to initialize and start the crawler and ETL processor
    each domain configuration processed in its own process.
    each process runs an event loop that handles both crawling and ETL processing tasks.
    """

    # Ensure data and state paths exist
    os.makedirs(DATA_PATH, exist_ok=True)
    os.makedirs(STATE_PATH, exist_ok=True)

    processes = []

    # setup a global data store and visited URLs across processes.
    mp_manager = multiprocessing.Manager()
    visited_urls = mp_manager.dict()
    global_data_store = mp_manager.dict()

    # Load previous state if available
    global_data_store, visited_urls = load_state_from_file(
        mp_manager, 
        global_data_store,
        visited_urls,
    )
    
    
    for config in configs:
        print(f"Starting processes for domain: {config['domain']}")

        # Extract crawler and ETL processor configurations
        crawler_config = config.get("crawler", {})
        etl_processor_config = config.get("etl_processor", {})
        
        # Initialize queues for each domain and store them in the global data store.
        if config["domain"] not in global_data_store:
            data_queue = mp_manager.Queue()
            url_queue = mp_manager.Queue()
            global_data_store[config["domain"]] = {
                "url_queue": url_queue,
                "data_queue": data_queue
            }
            seed_urls = crawler_config.get("seed_urls", [])
            for url in seed_urls:
                url_queue.put(url)
        
        del crawler_config["seed_urls"]

        crawler_config["global_data_store"] = global_data_store
        etl_processor_config["global_data_store"] = global_data_store

        crawler_config["domain"] = config["domain"]
        etl_processor_config["domain"] = config["domain"]

        crawler_config["visited_urls"] = visited_urls
        etl_processor_config["visited_urls"] = visited_urls

        # Set common headers if not already specified
        if "http_headers" not in crawler_config:
            crawler_config["http_headers"] = common_headers

        # Create instances of Crawler and ETLProcessor
        crawler = Crawler(**crawler_config)
        etl_processor = ETLProcessor(**etl_processor_config)

        # Start a new process
        p = multiprocessing.Process(
            target=run_loop_in_process, 
            args=(crawler, etl_processor) # Pass the instances as arguments
        )
        p.start()
        processes.append(p)
    

    signal.signal(
        signal.SIGINT, 
        lambda signum, frame: signal_handler(
            signum, 
            frame, 
            processes, 
            global_data_store, 
            visited_urls
        )
    )

    # Wait for all processes to complete
    try:
        for p in processes:
            p.join()
        
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

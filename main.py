import asyncio
import signal
import multiprocessing

from config import common_headers, configs
from services.crawler import Crawler
from services.etl_processor import ETLProcessor

def main():
    """
    Main function to initialize and start the crawler and ETL processor
    each domain configuration processed in its own process.
    each process runs an event loop that handles both crawling and ETL processing tasks.
    """

    processes = []

    # setup a global data store and visited URLs across processes.
    mp_manager = multiprocessing.Manager()
    visited_urls = mp_manager.dict()
    global_data_store = mp_manager.dict()
    
    for config in configs:
        print(f"Starting processes for domain: {config['domain']}")
        
        # Initialize queues for each domain and store them in the global data store.
        data_queue = mp_manager.Queue()
        url_queue = mp_manager.Queue()
        global_data_store[config["domain"]] = {
            "url_queue": url_queue,
            "data_queue": data_queue
        }

        # Extract crawler and ETL processor configurations
        crawler_config = config.get("crawler", {})
        etl_processor_config = config.get("etl_processor", {})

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

        def run_loop_in_process(crawler_instance, etl_processor_instance):
            """
            Run an event loop in a separate process to handle crawling and ETL processing.
            
            :param crawler_instance: Description
            :param etl_processor_instance: Description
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

        # Start a new process
        p = multiprocessing.Process(
            target=run_loop_in_process, 
            args=(crawler, etl_processor) # Pass the instances as arguments
        )
        p.start()
        processes.append(p)
    

    def signal_handler(signum, frame):
        """
        Handle termination signals to gracefully shut down all worker processes.
        
        :param signum: Description
        :param frame: Description
        """
        print("\nTermination signal received. Shutting down worker processes...")
        
        for p in processes:
            if p.is_alive():
                p.terminate()

    signal.signal(signal.SIGINT, signal_handler)

    # Wait for all processes to complete
    try:
        for p in processes:
            p.join()
        
    except KeyboardInterrupt:
        signal_handler(None, None)


if __name__ == "__main__":
    main()

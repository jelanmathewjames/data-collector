from decouple import config as env_config


# Load GROQ API keys from environment variable and split into a list
# for rotating keys to handle rate limits.
GROQ_API_KEY = list(env_config("GROQ_API_KEY").split(","))
NUM_GROQ_KEYS = len(GROQ_API_KEY)

# Paths for storing data and state information.
DATA_PATH = env_config("DATA_PATH", default="data/")
STATE_PATH = env_config("STATE_PATH", default="state/")

# Common HTTP headers to mimic a standard web browser.
common_headers = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Referer": "https://www.google.com/",
}


# Domain-specific configurations for crawling and ETL processing.
"""
Config structure:
{
    "domain": "example.com",
    "crawler": {
        "seed_urls": [...],
        "http_headers": {...},
        ...
    },
    "etl_processor": {
        "file_type": "data/csv",
        "data_header_keys": [...],
        "prompt": "...",
        ...
    }
}
"""
configs = [
        {
            "domain": "dir.indiamart.com",
            "crawler": {
                "seed_urls" : [
                    "https://dir.indiamart.com/industry/agro-farm.html",
                    "https://dir.indiamart.com/industry/industrial-supplies.html",
                    "https://dir.indiamart.com/industry/plant-machinery.html",
                    "https://dir.indiamart.com/industry/medical-pharma.html",
                    "https://dir.indiamart.com/industry/drugs-medicines.html",
                    "https://dir.indiamart.com/industry/electronic-goods.html",
                    "https://dir.indiamart.com/industry/builders-hardware.html"
                ]
            },
            "etl_processor": {
                "file_type": "data/csv",
                "data_header_keys" : [
                    "product_name",
                    "category",
                    "supplier_name",
                    "price",
                    "moq",
                    "location",
                    "supplier_type",
                    "rating",
                    "reviews_count",
                    "keywords",
                    "url",
                    "date_scraped"
                ],
                "prompt": """
                            You are an expert data extraction and classification engine. Your task is to process raw, messy web-scraped content and extract only **individual product listings**.

                            **STRICT OUTPUT REQUIREMENT (CRITICAL):**
                            Your final output MUST be a single, valid JSON array of objects.
                            **The entire JSON array MUST be enclosed by the markdown code fences ```json and ```.**
                            Do not include any text, explanation, or commentary outside of the JSON fences.

                            ---

                            ## Exclusion and Inclusion Rules

                            **EXCLUSION RULE 1 (MANDATORY DATA):** A listing must be **excluded** if it fails any of the following checks:
                            1.  It is NOT a specific, extractable product listing (e.g., it is a general category or subcategory link).
                            2.  It does NOT fit unambiguously into one of the five categories below.
                            3.  It **LACKS A DEFINABLE PRICE**. The "price" field MUST NOT be null.

                            **EXCLUSION RULE 2 (SUBCATEGORY FILTER):** Exclude any text that represents a general category, subcategory name, or a link (e.g., "Organic Food Grains & Vegetables" or "View All CNC Machines"). Only extract data for specific, single products.

                            If zero products pass all exclusion rules, return an empty array: `[]`.

                            ---

                            ## Product Categories (Use THESE STRINGS ONLY)

                            The value for the **"category"** field **MUST** be one of these five exact strings:

                            1.  **Industrial Machinery & Equipment, Spare parts**
                            2.  **Consumer and Industrial Electronics & Electricals**
                            3.  **Construction Materials & Tools**
                            4.  **Health Care, Pharmaceuticals Medical & Laboratory Equipment**
                            5.  **Food, Beverages & Agriculture Products**

                            ---

                            ## Required Output JSON Schema

                            ```json
                            {
                                "product_name": "string",
                                "category": "string (MUST use one of the five exact names listed above)",
                                "supplier_name": "string",
                                "price": "number (price found - MUST NOT BE NULL)",
                                "moq": "number (Minimum Order Quantity)",
                                "location": "string (City, Country)",
                                "supplier_type": "string (e.g., Manufacturer, Distributor, Trader)",
                                "rating": "number (0.0 to 5.0, use null if not available)",
                                "reviews_count": "number (use 0 if not available)",
                                "keywords": "array of strings (3-5 relevant product keywords)",
                                "url": "string (URL to the product page)",
                                "date_scraped": "string (YYYY-MM-DD, fixed to 2025-12-06)"
                            }
                        """
            }
        }
    ]
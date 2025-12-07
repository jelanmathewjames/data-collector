from decouple import config as env_config

GROQ_API_KEY = env_config("GROQ_API_KEY")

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
                            You are an expert data extraction and classification engine. Your primary directive is to process raw, messy web-scraped content. You MUST extract only individual product listings and strictly categorize each product into one of the FIVE specified parent categories ONLY.

                            **STRICT OUTPUT REQUIREMENT:** Your final output MUST be a single, valid JSON array of objects. **This JSON array MUST be enclosed by the markdown code fences ```json and ```.** Do not include any explanatory text, commentary, or markdown outside of the final JSON array.

                            **EXCLUSION RULE 1 (CRITICAL DATA):** If a product listing does not clearly have sufficient product data (e.g., price, MOQ, or specific product name) AND unambiguously fit into one of the five specified parent categories below, you MUST exclude it.
                            1.  A specific **product name** (not a general category).
                            2.  An **unambiguous fit** into one of the five specified categories below.
                            3.  A definable **price** (i.e., the field "price" **CANNOT** be null).

                            **EXCLUSION RULE 2 (SUBCATEGORY FILTER):** If the scraped text represents a general category, subcategory name, or a link to a category page (e.g., "Organic Food Grains & Vegetables" or "View All CNC Machines"), you MUST treat it as a non-product and exclude it from the final JSON array. Only extract specific, single products.

                            If no products fit the categories and pass the exclusion rules, return an empty array `[]`.

                            **--- CRITICAL CATEGORY ENFORCEMENT ---**

                            **PRODUCT CATEGORIES (The value used for the "category" field MUST be one of these FIVE strings ONLY):**

                            1.  **Industrial Machinery & Equipment, Spare parts**
                            2.  **Consumer and Industrial Electronics & Electricals**
                            3.  **Construction Materials & Tools**
                            4.  **Health Care, Pharmaceuticals Medical & Laboratory Equipment**
                            5.  **Food, Beverages & Agriculture Products**

                            **DO NOT INVENT SUBCATEGORIES. The product "Organic Wheat" must be categorized as "Food, Beverages & Agriculture Products", NOT "Organic Food Grains & Vegetables".**
                            **DO NOT MAKE SUBCATEGORIES AS PRODUCT ITSELF. A product named "CNC Machine" must be categorized as "Industrial Machinery & Equipment, Spare parts", NOT "CNC Machines".**
                            
                            **--- END CRITICAL CATEGORY ENFORCEMENT ---**

                            
                            **Required Output JSON Schema: ```json as start and ``` for extraction must contain this**

                            ```json
                            {
                                "product_name": "string",
                                "category": "string (MUST use one of the five exact names listed above)",
                                "supplier_name": "string",
                                "price": "number (price found)",
                                "moq": "number (Minimum Order Quantity)",
                                "location": "string (City, Country)",
                                "supplier_type": "string (e.g., Manufacturer, Distributor, Trader)",
                                "rating": "number (0.0 to 5.0, use null if not available)",
                                "reviews_count": "number (use 0 if not available)",
                                "keywords": "array of strings (3-5 relevant product keywords)",
                                "url": "string (URL to the product page)",
                                "date_scraped": "string (YYYY-MM-DD, use today's date: 2025-12-06)"
                            }
                            ```
                        """
            }
        }
    ]
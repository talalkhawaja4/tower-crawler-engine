# Adaptive Bounding-Box Tower Crawler (Demo)

A robust, efficient crawler designed to scrape geospatial data across large regions using quadtree-based spatial subdivision.

## Features
- **Spatial Subdivision:** Uses recursive quadtree logic to split large bounding boxes into smaller, manageable search areas, minimizing redundant API requests.
- **Concurrent Scraping:** Implements multi-threaded Selenium automation for rapid data extraction.
- **Resilient Pipeline:** Includes proxy management, retry logic, and diagnostic diagnostics for API stability.

## Technical Challenges & Solutions

### Network Throttling & Proxy Management
- **The Challenge:** High-volume API requests trigger rate limits and IP bans from mapping providers.
- **The Solution:** Implemented a middleware layer for automatic proxy rotation (rotating residential proxies every N requests) and dynamic wait-times (exponential backoff) to mimic human behavior.

### Large-Scale Data Consistency
- **The Challenge:** Scraping nationwide data leads to partial failures and data duplication.
- **The Solution:** Used an idempotent processing pattern. Every record is hashed against a unique identifier before insertion into the local PostgreSQL/SQLite database to ensure data deduplication regardless of crawl restarts.

### Browser Automation Efficiency
- **The Challenge:** Heavy JS-based rendering in Selenium is resource-intensive.
- **The Solution:** Developed a dual-browser strategy; lightweight HEADLESS mode for discovery, and specialized rendering only when specific DOM elements fail to load in the initial request.

## Setup
1. `pip install -r requirements.txt`
2. `python main.py --bounds=US`

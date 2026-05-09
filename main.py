#!/usr/bin/env python3
"""
Adaptive Bounding-Box Tower Crawler
Efficiently scrapes cell tower data using quadtree spatial subdivision.
"""

import os
import sys
import time
import json
import sqlite3
import logging
import datetime
import tempfile
from pathlib import Path
from typing import Optional, Dict, List, Tuple
from dataclasses import dataclass

import pandas as pd
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.chrome.options import Options
from selenium.common.exceptions import WebDriverException, TimeoutException
from webdriver_manager.chrome import ChromeDriverManager
from urllib3.exceptions import ReadTimeoutError as URLLib3ReadTimeout


# ... (Scrubbed for demo) ...
# Configuration
class Config:
    API_BASE = "https://api.example-service.com" # Placeholder
    # ...
    US_BOUNDS = { # Placeholder values
        'ne_lat': 49.0, 'ne_lon': -66.0,
        'sw_lat': 24.0, 'sw_lon': -125.0
    }
    
    # Validation bounds (with small buffer for edge cases)
    VALID_BOUNDS = {
        'min_lat': 32.0,   # Allow slightly south of scan area
        'max_lat': 49.0,   # Allow slightly north of scan area
        'min_lon': -125.0, # Allow slightly west of scan area
        'max_lon': -66.0   # Allow slightly east of scan area
    }
    
    # Initial tile size (degrees) - will be subdivided as needed
    INITIAL_TILE_SIZE = 1.0  # ~69 miles at equator
    
    # Minimum tile size (degrees) - ~300ft
    MIN_TILE_SIZE = 0.001
    
    # Rate limiting
    REQUEST_DELAY_SECONDS = 20
    
    # Paths
    DB_FILE = Path("tower_crawler.db")
    OUTPUT_DIR = Path("output")
    LOG_FILE = OUTPUT_DIR / "crawler.log"
    HEARTBEAT_FILE = OUTPUT_DIR / "heartbeat.json"
    
    # Export formats
    CSV_FILE = OUTPUT_DIR / "towers.csv"
    JSONL_FILE = OUTPUT_DIR / "towers.jsonl"
    JSON_FILE = OUTPUT_DIR / "towers.json"


# =========================
# Setup
# =========================

config = Config()
config.OUTPUT_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(config.LOG_FILE, encoding="utf-8"),
    ],
)
log = logging.getLogger("crawler")


# =========================
# Geographic Validation
# =========================

def is_valid_coordinate(lat: float, lon: float) -> bool:
    """Check if coordinates are within valid US bounds."""
    return (
        config.VALID_BOUNDS['min_lat'] <= lat <= config.VALID_BOUNDS['max_lat'] and
        config.VALID_BOUNDS['min_lon'] <= lon <= config.VALID_BOUNDS['max_lon']
    )


def validate_tower_data(towers: List[Dict], tile: Dict) -> Dict:
    """
    Validate tower data for geographic anomalies.
    Returns dict with validation results and categorized towers.
    """
    valid_towers = []
    out_of_bounds = []
    missing_coords = []
    
    for tower in towers:
        lat = tower.get('latitude')
        lon = tower.get('longitude')
        
        # Check for missing coordinates
        if lat is None or lon is None:
            missing_coords.append(tower)
            continue
        
        # Check if coordinates are within valid US bounds
        if is_valid_coordinate(lat, lon):
            valid_towers.append(tower)
        else:
            out_of_bounds.append(tower)
    
    # Additional check: towers should be near the requested tile
    # Allow some buffer for towers on boundaries
    tile_buffer = 0.1  # ~7 miles
    tile_ne_lat = tile['bounds_ne_lat'] + tile_buffer
    tile_ne_lon = tile['bounds_ne_lon'] + tile_buffer
    tile_sw_lat = tile['bounds_sw_lat'] - tile_buffer
    tile_sw_lon = tile['bounds_sw_lon'] - tile_buffer
    
    far_from_tile = []
    near_tile = []
    
    for tower in valid_towers:
        lat = tower['latitude']
        lon = tower['longitude']
        
        if (tile_sw_lat <= lat <= tile_ne_lat and 
            tile_sw_lon <= lon <= tile_ne_lon):
            near_tile.append(tower)
        else:
            far_from_tile.append(tower)
    
    return {
        'valid': near_tile,
        'far_from_tile': far_from_tile,
        'out_of_bounds': out_of_bounds,
        'missing_coords': missing_coords,
        'total': len(towers)
    }


# =========================
# Database
# =========================

class Database:
    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.conn: Optional[sqlite3.Connection] = None
        self._init_db()
    
    def _init_db(self):
        """Initialize database schema."""
        self.conn = sqlite3.connect(str(self.db_path))
        self.conn.row_factory = sqlite3.Row
        
        # Tiles table
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS tiles (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bounds_ne_lat REAL NOT NULL,
                bounds_ne_lon REAL NOT NULL,
                bounds_sw_lat REAL NOT NULL,
                bounds_sw_lon REAL NOT NULL,
                depth INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'queued',
                tower_count INTEGER DEFAULT 0,
                has_more BOOLEAN DEFAULT 0,
                retry_count INTEGER DEFAULT 0,
                last_error TEXT,
                last_error_type TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Towers table with composite unique constraint
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS towers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                rat TEXT NOT NULL,
                region_id TEXT NOT NULL,
                site_id TEXT NOT NULL,
                provider_id TEXT,
                latitude REAL,
                longitude REAL,
                raw_json TEXT NOT NULL,
                first_seen_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(rat, region_id, site_id, provider_id)
            )
        """)
        
        # Anomalies table - track suspicious responses
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS anomalies (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tile_id INTEGER,
                anomaly_type TEXT NOT NULL,
                description TEXT,
                tower_data TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (tile_id) REFERENCES tiles(id)
            )
        """)
        
        # Failed requests log - detailed error tracking
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS failed_requests (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tile_id INTEGER,
                error_type TEXT NOT NULL,
                error_message TEXT,
                http_status TEXT,
                retry_attempt INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (tile_id) REFERENCES tiles(id)
            )
        """)
        
        # Indexes for performance
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_tiles_status ON tiles(status)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_tiles_depth ON tiles(depth)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_towers_composite ON towers(rat, region_id, site_id, provider_id)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_anomalies_type ON anomalies(anomaly_type)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_failed_requests_error ON failed_requests(error_type)")
        
        self.conn.commit()
        log.info(f"Database initialized: {self.db_path}")
    
    def seed_initial_tiles(self):
        """Create initial tile grid covering the US."""
        cursor = self.conn.cursor()
        
        # Check if already seeded
        cursor.execute("SELECT COUNT(*) FROM tiles")
        if cursor.fetchone()[0] > 0:
            log.info("Tiles already seeded, skipping initialization")
            return
        
        bounds = config.US_BOUNDS
        tile_size = config.INITIAL_TILE_SIZE
        
        tiles = []
        lat = bounds['sw_lat']
        while lat < bounds['ne_lat']:
            lon = bounds['sw_lon']
            while lon < bounds['ne_lon']:
                tiles.append((
                    min(lat + tile_size, bounds['ne_lat']),  # ne_lat
                    min(lon + tile_size, bounds['ne_lon']),  # ne_lon
                    lat,  # sw_lat
                    lon,  # sw_lon
                    0,  # depth
                ))
                lon += tile_size
            lat += tile_size
        
        cursor.executemany("""
            INSERT INTO tiles (bounds_ne_lat, bounds_ne_lon, bounds_sw_lat, bounds_sw_lon, depth)
            VALUES (?, ?, ?, ?, ?)
        """, tiles)
        
        self.conn.commit()
        log.info(f"Seeded {len(tiles)} initial tiles")
    
    def get_next_tile(self) -> Optional[Dict]:
        """Get the next queued tile to process, prioritizing tiles with fewer retries."""
        cursor = self.conn.cursor()
        cursor.execute("""
            SELECT * FROM tiles 
            WHERE status = 'queued' 
            ORDER BY retry_count ASC, depth ASC, id ASC 
            LIMIT 1
        """)
        row = cursor.fetchone()
        return dict(row) if row else None
    
    def update_tile_status(self, tile_id: int, status: str, tower_count: int = 0, 
                          has_more: bool = False, error: Optional[str] = None,
                          error_type: Optional[str] = None):
        """Update tile processing status."""
        # Increment retry count if this is an error
        if status == 'error':
            self.conn.execute("""
                UPDATE tiles 
                SET status = ?, tower_count = ?, has_more = ?, last_error = ?, 
                    last_error_type = ?, retry_count = retry_count + 1, updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """, (status, tower_count, has_more, error, error_type, tile_id))
        else:
            self.conn.execute("""
                UPDATE tiles 
                SET status = ?, tower_count = ?, has_more = ?, last_error = ?, 
                    last_error_type = ?, updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """, (status, tower_count, has_more, error, error_type, tile_id))
        self.conn.commit()
    
    def subdivide_tile(self, tile: Dict):
        """Subdivide a tile into 4 quadrants."""
        ne_lat, ne_lon = tile['bounds_ne_lat'], tile['bounds_ne_lon']
        sw_lat, sw_lon = tile['bounds_sw_lat'], tile['bounds_sw_lon']
        mid_lat = (ne_lat + sw_lat) / 2
        mid_lon = (ne_lon + sw_lon) / 2
        new_depth = tile['depth'] + 1
        
        # Create 4 child tiles: NE, NW, SE, SW
        children = [
            (ne_lat, ne_lon, mid_lat, mid_lon, new_depth),  # NE
            (ne_lat, mid_lon, mid_lat, sw_lon, new_depth),  # NW
            (mid_lat, ne_lon, sw_lat, mid_lon, new_depth),  # SE
            (mid_lat, mid_lon, sw_lat, sw_lon, new_depth),  # SW
        ]
        
        cursor = self.conn.cursor()
        cursor.executemany("""
            INSERT INTO tiles (bounds_ne_lat, bounds_ne_lon, bounds_sw_lat, bounds_sw_lon, depth)
            VALUES (?, ?, ?, ?, ?)
        """, children)
        
        # Mark parent as done (subdivided)
        self.update_tile_status(tile['id'], 'done', tile['tower_count'], tile['has_more'])
        
        log.info(f"Subdivided tile {tile['id']} (depth {tile['depth']}) into 4 children at depth {new_depth}")
    
    def insert_towers(self, towers: List[Dict]) -> Tuple[int, int]:
        """Insert towers, ignoring duplicates. Returns (inserted, skipped)."""
        inserted = 0
        skipped = 0
        
        for tower in towers:
            try:
                self.conn.execute("""
                    INSERT INTO towers (rat, region_id, site_id, provider_id, latitude, longitude, raw_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (
                    tower.get('RAT', ''),
                    tower.get('regionID', ''),
                    tower.get('siteID', ''),
                    tower.get('providerID', ''),  # May be None
                    tower.get('latitude'),
                    tower.get('longitude'),
                    json.dumps(tower)
                ))
                inserted += 1
            except sqlite3.IntegrityError:
                # Duplicate - already exists
                skipped += 1
        
        self.conn.commit()
        return inserted, skipped
    
    def log_anomaly(self, tile_id: int, anomaly_type: str, description: str, tower_data: Optional[List[Dict]] = None):
        """Log geographic or data anomalies for investigation."""
        self.conn.execute("""
            INSERT INTO anomalies (tile_id, anomaly_type, description, tower_data)
            VALUES (?, ?, ?, ?)
        """, (
            tile_id,
            anomaly_type,
            description,
            json.dumps(tower_data) if tower_data else None
        ))
        self.conn.commit()
    
    def log_failed_request(self, tile_id: int, error_type: str, error_message: str, 
                          http_status: Optional[str] = None, retry_attempt: int = 0):
        """Log failed API request for debugging and retry strategy."""
        self.conn.execute("""
            INSERT INTO failed_requests (tile_id, error_type, error_message, http_status, retry_attempt)
            VALUES (?, ?, ?, ?, ?)
        """, (tile_id, error_type, error_message, http_status, retry_attempt))
        self.conn.commit()
    
    def mark_tile_for_retry(self, tile_id: int, error_type: str, error_message: str):
        """Mark a tile for retry (changes status back to 'queued')."""
        cursor = self.conn.cursor()
        cursor.execute("SELECT retry_count FROM tiles WHERE id = ?", (tile_id,))
        current_retries = cursor.fetchone()[0]
        
        # Allow up to 5 retries per tile
        MAX_RETRIES = 5
        
        if current_retries < MAX_RETRIES:
            self.conn.execute("""
                UPDATE tiles 
                SET status = 'queued', last_error = ?, last_error_type = ?, 
                    retry_count = retry_count + 1, updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """, (error_message, error_type, tile_id))
            self.conn.commit()
            return True
        else:
            # Too many retries - mark as permanent failure
            self.conn.execute("""
                UPDATE tiles 
                SET status = 'failed', last_error = ?, last_error_type = ?, 
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """, (f"Max retries ({MAX_RETRIES}) exceeded", error_type, tile_id))
            self.conn.commit()
            return False
    
    def get_stats(self) -> Dict:
        """Get crawler statistics."""
        cursor = self.conn.cursor()
        
        # Tile stats
        cursor.execute("SELECT status, COUNT(*) FROM tiles GROUP BY status")
        tile_stats = {row[0]: row[1] for row in cursor.fetchall()}
        
        # Tower count
        cursor.execute("SELECT COUNT(*) FROM towers")
        tower_count = cursor.fetchone()[0]
        
        # Depth distribution
        cursor.execute("SELECT depth, COUNT(*) FROM tiles GROUP BY depth ORDER BY depth")
        depth_dist = {row[0]: row[1] for row in cursor.fetchall()}
        
        # Anomaly stats
        cursor.execute("SELECT anomaly_type, COUNT(*) FROM anomalies GROUP BY anomaly_type")
        anomaly_stats = {row[0]: row[1] for row in cursor.fetchall()}
        
        # Failed request stats
        cursor.execute("SELECT error_type, COUNT(*) FROM failed_requests GROUP BY error_type")
        failed_stats = {row[0]: row[1] for row in cursor.fetchall()}
        
        # Retry distribution
        cursor.execute("SELECT retry_count, COUNT(*) FROM tiles WHERE retry_count > 0 GROUP BY retry_count")
        retry_dist = {row[0]: row[1] for row in cursor.fetchall()}
        
        return {
            'tiles': tile_stats,
            'towers': tower_count,
            'depth_distribution': depth_dist,
            'anomalies': anomaly_stats,
            'failed_requests': failed_stats,
            'retry_distribution': retry_dist
        }


# =========================
# Browser Driver
# =========================

def build_driver() -> webdriver.Chrome:
    """Build headless Chrome driver."""
    chrome_options = Options()
    chrome_options.add_argument("--headless=new")
    chrome_options.add_argument("--disable-gpu")
    chrome_options.add_argument("--no-sandbox")
    chrome_options.add_argument("--disable-dev-shm-usage")
    chrome_options.add_argument("--disable-blink-features=AutomationControlled")
    chrome_options.add_argument(
        "--user-agent=Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    )
    
    # Set page load strategy to not wait for full load (important for JSON endpoints)
    chrome_options.page_load_strategy = 'eager'
    
    service = Service(ChromeDriverManager().install())
    driver = webdriver.Chrome(service=service, options=chrome_options)
    
    # Shorten timeout for better error handling
    driver.set_page_load_timeout(60)
    
    return driver


def initialize_session(driver: webdriver.Chrome):
    """
    Visit cellmapper.net to establish session and get JSESSIONID cookie.
    This is CRITICAL - the API won't return real data without a valid session.
    """
    log.info("Initializing session with cellmapper.net...")
    
    try:
        driver.get("https://www.cellmapper.net")
        time.sleep(3)  # Let page fully load and set cookies
        
        # Check if we got the required cookies
        cookies = driver.get_cookies()
        cookie_names = [c['name'] for c in cookies]
        
        if 'JSESSIONID' in cookie_names:
            log.info(f"✓ Session established successfully - cookies: {cookie_names}")
        else:
            log.warning(f"⚠ Session might not be valid - cookies: {cookie_names}")
        
        # Set up headers via CDP for all subsequent requests
        driver.execute_cdp_cmd('Network.enable', {})
        driver.execute_cdp_cmd('Network.setExtraHTTPHeaders', {
            'headers': {
                'Origin': 'https://www.cellmapper.net',
                'Referer': 'https://www.cellmapper.net/',
            }
        })
        log.info("✓ Headers configured (Origin, Referer)")
        
    except Exception as e:
        log.error(f"Failed to initialize session: {e}")
        raise


def refresh_session(driver: webdriver.Chrome):
    """
    Refresh the session to keep it alive.
    Call this periodically (e.g., every 20-30 minutes).
    """
    log.info("Refreshing session...")
    try:
        driver.get("https://www.cellmapper.net")
        time.sleep(2)
        log.info("✓ Session refreshed")
    except Exception as e:
        log.warning(f"Failed to refresh session: {e}")


# =========================
# API Fetcher
# =========================

def fetch_towers_in_bounds(driver: webdriver.Chrome, tile: Dict) -> Optional[Dict]:
    """
    Fetch towers within tile bounds using Selenium.
    Returns parsed JSON response or None on error.
    """
    url = (
        f"{config.API_BASE}/v6/getTowers"
        f"?MCC={config.MCC}"
        f"&MNC={config.MNC}"
        f"&RAT={config.RAT}"
        f"&boundsNELatitude={tile['bounds_ne_lat']}"
        f"&boundsNELongitude={tile['bounds_ne_lon']}"
        f"&boundsSWLatitude={tile['bounds_sw_lat']}"
        f"&boundsSWLongitude={tile['bounds_sw_lon']}"
        f"&filterFrequency=false"
        f"&showOnlyMine=false"
        f"&showUnverifiedOnly=false"
        f"&showENDCOnly=false"
        f"&cache={int(time.time() * 1000)}"
    )
    
    retries = 3
    for attempt in range(retries):
        try:
            driver.get(url)
            
            # Wait a moment for JSON to render
            time.sleep(2)
            
            # Extract JSON from page body
            body_text = driver.find_element("tag name", "body").text
            
            if not body_text.strip():
                log.warning(f"Empty response body (attempt {attempt + 1}/{retries})")
                time.sleep(2 ** attempt)
                continue
            
            # Check for rate limiting or error messages
            if "too many requests" in body_text.lower() or "rate limit" in body_text.lower():
                return {
                    'error': 'rate_limit',
                    'message': body_text[:200]
                }
            
            # Check for CAPTCHA or access denied
            if "captcha" in body_text.lower() or "access denied" in body_text.lower():
                return {
                    'error': 'captcha',
                    'message': body_text[:200]
                }
            
            # Parse JSON
            data = json.loads(body_text)
            
            # Check for API error responses
            if data.get('statusCode') == 'ERROR':
                return {
                    'error': 'api_error',
                    'message': data.get('message', 'Unknown API error')
                }
            
            return data
        
        except (json.JSONDecodeError, WebDriverException, TimeoutException, URLLib3ReadTimeout) as e:
            log.warning(f"Fetch error (attempt {attempt + 1}/{retries}): {e}")
            if attempt < retries - 1:
                time.sleep(2 ** attempt)
            else:
                log.error(f"Failed to fetch tile after {retries} attempts: {url}")
                return {
                    'error': 'fetch_failed',
                    'message': str(e)
                }
    
    return None


# =========================
# Heartbeat
# =========================

def write_heartbeat(db: Database, start_time: datetime.datetime):
    """Write progress heartbeat to JSON file."""
    stats = db.get_stats()
    
    payload = {
        "version": 2,
        "updated_at": datetime.datetime.utcnow().isoformat() + "Z",
        "run_start": start_time.isoformat() + "Z",
        "tiles": stats['tiles'],
        "total_towers": stats['towers'],
        "depth_distribution": stats['depth_distribution'],
        "anomalies": stats.get('anomalies', {}),
        "failed_requests": stats.get('failed_requests', {}),
        "retry_distribution": stats.get('retry_distribution', {})
    }
    
    # Atomic write
    tmp_fd, tmp_path = tempfile.mkstemp(prefix=".heartbeat.", dir=str(config.HEARTBEAT_FILE.parent))
    with os.fdopen(tmp_fd, 'w') as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp_path, config.HEARTBEAT_FILE)


# =========================
# Export
# =========================

def export_towers(db: Database):
    """Export towers to CSV, JSONL, and JSON."""
    log.info("Exporting towers to files...")
    
    cursor = db.conn.cursor()
    cursor.execute("SELECT * FROM towers ORDER BY id")
    rows = cursor.fetchall()
    
    if not rows:
        log.warning("No towers to export")
        return
    
    # Parse raw JSON for each tower
    towers = []
    for row in rows:
        tower_dict = dict(row)
        tower_dict['parsed_data'] = json.loads(tower_dict['raw_json'])
        towers.append(tower_dict)
    
    # CSV
    df = pd.DataFrame([
        {
            'id': t['id'],
            'rat': t['rat'],
            'region_id': t['region_id'],
            'site_id': t['site_id'],
            'provider_id': t['provider_id'],
            'latitude': t['latitude'],
            'longitude': t['longitude'],
            'first_seen_at': t['first_seen_at'],
            'raw_json': t['raw_json']
        }
        for t in towers
    ])
    df.to_csv(config.CSV_FILE, index=False)
    log.info(f"Exported {len(towers)} towers to {config.CSV_FILE}")
    
    # JSONL
    with open(config.JSONL_FILE, 'w') as f:
        for t in towers:
            f.write(json.dumps(t['parsed_data']) + '\n')
    log.info(f"Exported to {config.JSONL_FILE}")
    
    # JSON
    with open(config.JSON_FILE, 'w') as f:
        json.dump([t['parsed_data'] for t in towers], f, indent=2)
    log.info(f"Exported to {config.JSON_FILE}")


# =========================
# Main Crawler Loop
# =========================

def main():
    start_time = datetime.datetime.utcnow()
    log.info("=" * 60)
    log.info("Adaptive Tower Crawler Starting")
    log.info("=" * 60)
    
    # Initialize database
    db = Database(config.DB_FILE)
    db.seed_initial_tiles()
    
    # Initialize browser
    driver = build_driver()
    
    # CRITICAL: Establish session before making any API calls
    initialize_session(driver)
    
    try:
        processed = 0
        total_inserted = 0
        total_skipped = 0
        last_session_refresh = time.time()
        SESSION_REFRESH_INTERVAL = 20 * 60  # 20 minutes in seconds
        
        while True:
            # Get next tile
            tile = db.get_next_tile()
            if not tile:
                log.info("No more tiles to process - crawl complete!")
                break
            
            log.info(f"Processing tile {tile['id']} (depth={tile['depth']}, retry={tile['retry_count']}, bounds={tile['bounds_sw_lat']:.3f},{tile['bounds_sw_lon']:.3f} to {tile['bounds_ne_lat']:.3f},{tile['bounds_ne_lon']:.3f})")
            
            # Fetch towers
            response = fetch_towers_in_bounds(driver, tile)
            
            if response is None:
                db.log_failed_request(tile['id'], 'null_response', 'fetch_towers_in_bounds returned None', retry_attempt=tile['retry_count'])
                db.mark_tile_for_retry(tile['id'], 'null_response', 'fetch_towers_in_bounds returned None')
                continue
            
            # Check for error responses
            if 'error' in response:
                error_type = response['error']
                error_msg = response.get('message', 'Unknown error')
                
                log.error(f"⚠ API Error on tile {tile['id']}: {error_type} - {error_msg}")
                db.log_failed_request(tile['id'], error_type, error_msg, retry_attempt=tile['retry_count'])
                
                if error_type == 'rate_limit':
                    log.warning("Rate limit hit! Waiting 60 seconds before continuing...")
                    time.sleep(60)
                    db.mark_tile_for_retry(tile['id'], error_type, error_msg)
                    continue
                
                elif error_type == 'captcha':
                    log.error("⚠⚠⚠ CAPTCHA DETECTED! Manual intervention needed.")
                    log.error("The script will pause. Please:")
                    log.error("1. Open a browser and visit www.cellmapper.net")
                    log.error("2. Solve any CAPTCHA if present")
                    log.error("3. Press Enter here to continue...")
                    input()
                    
                    # Refresh session after manual CAPTCHA solve
                    refresh_session(driver)
                    last_session_refresh = time.time()
                    db.mark_tile_for_retry(tile['id'], error_type, error_msg)
                    continue
                
                else:
                    # Other errors - retry
                    db.mark_tile_for_retry(tile['id'], error_type, error_msg)
                    continue
            
            # Extract data
            towers = response.get('responseData', [])
            has_more_flag = response.get('hasMore', False)
            tower_count = len(towers)
            
            log.info(f"Tile {tile['id']}: received {tower_count} towers, hasMore={has_more_flag}")
            
            # Validate tower coordinates
            validation = validate_tower_data(towers, tile)
            
            # Log validation results
            log.info(
                f"Validation: {len(validation['valid'])} valid, "
                f"{len(validation['far_from_tile'])} far from tile, "
                f"{len(validation['out_of_bounds'])} out of US bounds, "
                f"{len(validation['missing_coords'])} missing coords"
            )
            
            # Handle anomalies
            if validation['out_of_bounds']:
                log.warning(
                    f"⚠ ANOMALY: {len(validation['out_of_bounds'])} towers out of US bounds!"
                )
                db.log_anomaly(
                    tile['id'],
                    'out_of_bounds',
                    f"{len(validation['out_of_bounds'])} towers outside valid US coordinates",
                    validation['out_of_bounds'][:5]  # Log first 5 examples
                )
                
                # Print examples for debugging
                for t in validation['out_of_bounds'][:3]:
                    log.warning(
                        f"  Example: siteID={t.get('siteID')} at "
                        f"({t.get('latitude')}, {t.get('longitude')})"
                    )
            
            if validation['far_from_tile']:
                log.warning(
                    f"⚠ ANOMALY: {len(validation['far_from_tile'])} towers far from requested tile"
                )
                db.log_anomaly(
                    tile['id'],
                    'far_from_tile',
                    f"{len(validation['far_from_tile'])} towers outside tile bounds (with buffer)",
                    validation['far_from_tile'][:5]
                )
            
            if validation['missing_coords']:
                log.warning(
                    f"⚠ ANOMALY: {len(validation['missing_coords'])} towers missing coordinates"
                )
                db.log_anomaly(
                    tile['id'],
                    'missing_coords',
                    f"{len(validation['missing_coords'])} towers with null lat/lon",
                    validation['missing_coords'][:5]
                )
            
            # Decision: What to do if significant anomalies detected?
            anomaly_ratio = (
                len(validation['out_of_bounds']) + len(validation['far_from_tile'])
            ) / max(tower_count, 1)
            
            if anomaly_ratio > 0.5 and tower_count > 0:
                # More than 50% of towers are anomalous - might be a bad session
                log.error(
                    f"⚠⚠⚠ CRITICAL: {anomaly_ratio*100:.1f}% of towers are anomalous! "
                    f"Session might be invalid."
                )
                
                # Option 1: Refresh session and retry this tile
                log.info("Attempting to refresh session and requeue tile...")
                refresh_session(driver)
                last_session_refresh = time.time()
                
                # Mark tile as error so it gets retried
                db.update_tile_status(
                    tile['id'], 
                    'error',
                    error_type='high_anomaly_ratio',
                    error=f"High anomaly ratio: {anomaly_ratio*100:.1f}%"
                )
                db.mark_tile_for_retry(tile['id'], 'high_anomaly_ratio', f"{anomaly_ratio*100:.1f}% anomalous towers")
                
                # Don't wait the full rate limit - retry faster
                time.sleep(5)
                continue
            
            # Insert only valid towers
            valid_towers = validation['valid']
            inserted, skipped = db.insert_towers(valid_towers)
            total_inserted += inserted
            total_skipped += skipped
            
            # Check for overflow
            is_overflow = (tower_count == 50) or has_more_flag
            tile_size = tile['bounds_ne_lat'] - tile['bounds_sw_lat']
            
            if is_overflow and tile_size > config.MIN_TILE_SIZE:
                log.info(f"Tile {tile['id']} overflowed (count={tower_count}, hasMore={has_more_flag}) - subdividing")
                db.subdivide_tile(tile)
            elif is_overflow and tile_size <= config.MIN_TILE_SIZE:
                log.warning(f"Tile {tile['id']} at min size but still overflowing - marking as overflow_min")
                db.update_tile_status(tile['id'], 'overflow_min', len(valid_towers), has_more_flag)
            else:
                db.update_tile_status(tile['id'], 'done', len(valid_towers), has_more_flag)
            
            processed += 1
            
            # Periodic session refresh (every 20 minutes)
            if time.time() - last_session_refresh > SESSION_REFRESH_INTERVAL:
                refresh_session(driver)
                last_session_refresh = time.time()
            
            # Periodic heartbeat
            if processed % 10 == 0:
                write_heartbeat(db, start_time)
                log.info(f"Progress: {processed} tiles processed, {total_inserted} towers inserted, {total_skipped} duplicates skipped")
            
            # Rate limit
            log.info(f"Waiting {config.REQUEST_DELAY_SECONDS}s (rate limit)...")
            time.sleep(config.REQUEST_DELAY_SECONDS)
        
        # Final export
        log.info("Exporting final results...")
        export_towers(db)
        
        # Final heartbeat
        write_heartbeat(db, start_time)
        
        # Final stats
        stats = db.get_stats()
        log.info("=" * 60)
        log.info("Crawl Complete!")
        log.info(f"Total towers collected: {stats['towers']}")
        log.info(f"Tile status: {stats['tiles']}")
        if stats.get('anomalies'):
            log.info(f"Anomalies detected: {stats['anomalies']}")
        log.info("=" * 60)
    
    finally:
        driver.quit()


if __name__ == "__main__":
    main()

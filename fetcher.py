import requests
from bs4 import BeautifulSoup
import logging
import time
import re
from urllib.parse import urljoin, urlparse, parse_qs, unquote
import base64
import json
import hashlib
import random
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import os
import sys
import traceback
import urllib.parse

# Create uploads directory if it doesn't exist
os.makedirs("uploads", exist_ok=True)

# Configure logging with verbose output
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(os.path.join("uploads", 'fetcher.log'))
    ]
)
logger = logging.getLogger(__name__)

# Get environment variables
logger.debug("Loading environment variables")
WP_SITE_URL = os.getenv('WP_SITE_URL')
WP_USERNAME = os.getenv('WP_USERNAME')
WP_APP_PASSWORD = os.getenv('WP_APP_PASSWORD')
COUNTRY = os.getenv('COUNTRY')
KEYWORD = os.getenv('KEYWORD', '')  # Optional keyword
LICENSE_KEY = os.getenv('LICENSE_KEY', '')  # License key for full data access

# URL encode country and keyword for LinkedIn search
COUNTRY_ENCODED = urllib.parse.quote(COUNTRY or 'Worldwide')
KEYWORD_ENCODED = urllib.parse.quote(KEYWORD) if KEYWORD else ''

logger.debug(f"Environment variables: WP_SITE_URL={WP_SITE_URL}, WP_USERNAME={WP_USERNAME}, "
             f"WP_APP_PASSWORD={'***' if WP_APP_PASSWORD else None}, COUNTRY={COUNTRY}, "
             f"KEYWORD={KEYWORD}, LICENSE_KEY={'***' if LICENSE_KEY else None}")
logger.debug(f"Encoded search params: COUNTRY_ENCODED={COUNTRY_ENCODED}, KEYWORD_ENCODED={KEYWORD_ENCODED}")

# Constants for WordPress
WP_URL = f"{WP_SITE_URL}/wp-json/wp/v2/job-listings" if WP_SITE_URL else None
WP_COMPANY_URL = f"{WP_SITE_URL}/wp-json/wp/v2/company" if WP_SITE_URL else None
WP_MEDIA_URL = f"{WP_SITE_URL}/wp-json/wp/v2/media" if WP_SITE_URL else None
WP_JOB_TYPE_URL = f"{WP_SITE_URL}/wp-json/wp/v2/job_listing_type" if WP_SITE_URL else None
WP_JOB_REGION_URL = f"{WP_SITE_URL}/wp-json/wp/v2/job_listing_region" if WP_SITE_URL else None
WP_SAVE_COMPANY_URL = f"{WP_SITE_URL}/wp-json/fetcher/v1/save-company" if WP_SITE_URL else None
WP_SAVE_JOB_URL = f"{WP_SITE_URL}/wp-json/fetcher/v1/save-job" if WP_SITE_URL else None
WP_FETCHER_STATUS_URL = f"{WP_SITE_URL}/wp-json/fetcher/v1/get-status" if WP_SITE_URL else None
WP_CREDENTIALS_URL = f"{WP_SITE_URL}/wp-json/fetcher/v1/get-credentials" if WP_SITE_URL else None

PROCESSED_IDS_FILE = os.path.join("uploads", "processed_job_ids.json")
LAST_PAGE_FILE = os.path.join("uploads", "last_processed_page.txt")
JOBS_JSON_FILE = os.path.join("uploads", "scraped_jobs.json")  # NEW: Output JSON file

# HTTP headers for scraping
headers = {
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
}

# Valid license key
VALID_LICENSE_KEY = "A1B2C-3D4E5-F6G7H-8I9J0-K1L2M-3N4O5"
UNLICENSED_MESSAGE = 'Get license: https://mimusjobs.com/job-fetcher'

JOB_TYPE_MAPPING = {
    "Full-time": "full-time",
    "Part-time": "part-time",
    "Contract": "contract",
    "Temporary": "temporary",
    "Freelance": "freelance",
    "Internship": "internship",
    "Volunteer": "volunteer"
}

FRENCH_TO_ENGLISH_JOB_TYPE = {
    "Temps plein": "Full-time",
    "Temps partiel": "Part-time",
    "Contrat": "Contract",
    "Temporaire": "Temporary",
    "Indépendant": "Freelance",
    "Stage": "Internship",
    "Bénévolat": "Volunteer"
}

logger.debug(f"WordPress URLs configured: SAVE_JOB={WP_SAVE_JOB_URL}, SAVE_COMPANY={WP_SAVE_COMPANY_URL}")
logger.debug(f"Job type mappings: {JOB_TYPE_MAPPING}")
logger.debug(f"French to English job type mappings: {FRENCH_TO_ENGLISH_JOB_TYPE}")


def validate_license_key(license_key):
    """Validate license key - exact match required"""
    if not license_key:
        logger.warning("No LICENSE_KEY provided")
        return False

    if license_key.strip() == VALID_LICENSE_KEY:
        logger.info(f"License key validated successfully: {VALID_LICENSE_KEY[:8]}...")
        return True

    logger.warning(f"Invalid LICENSE_KEY. Expected: {VALID_LICENSE_KEY[:8]}... Got: {license_key[:8]}...")
    return False


def get_license_status():
    """Check license validity using LICENSE_KEY environment variable"""
    licensed = validate_license_key(LICENSE_KEY)

    if licensed:
        logger.info("License validated successfully - Full data access enabled")
        print("License: VALID (Full data access)")
        print(f" Key: {VALID_LICENSE_KEY[:16]}...")
    else:
        logger.warning("No valid license found - Basic data only")
        print("License: INVALID (Basic data only)")
        print(f" Get full license: https://mimusjobs.com/job-fetcher")
        print(f" Enter in WP Settings: A1B2C-3D4E5-F6G7H-8I9J0-K1L2M-3N4O5")

    return licensed


def validate_environment():
    """Validate required environment variables"""
    missing = []
    if not WP_SITE_URL:
        missing.append("WP_SITE_URL")
    if not WP_USERNAME:
        missing.append("WP_USERNAME")
    if not WP_APP_PASSWORD:
        missing.append("WP_APP_PASSWORD")
    if not COUNTRY:
        missing.append("COUNTRY")

    if missing:
        logger.error(f"Missing required environment variables: {', '.join(missing)}")
        raise ValueError(f"Missing required environment variables: {', '.join(missing)}")

    logger.info("All required environment variables validated successfully")
    logger.info(f"Search configuration: Country='{COUNTRY}', Keyword='{KEYWORD or 'ALL JOBS'}'")
    logger.info(f"License key received: {'Yes' if LICENSE_KEY else 'No'}")
    return True


def build_search_url(page=0):
    """Build LinkedIn search URL with optional keyword"""
    base_url = 'https://www.linkedin.com/jobs/search'
    params = {
        'keywords': KEYWORD_ENCODED,
        'location': COUNTRY_ENCODED,
        'start': str(page * 25)
    }

    if not KEYWORD:
        params.pop('keywords', None)

    query_string = '&'.join([f"{k}={v}" for k, v in params.items()])
    url = f"{base_url}?{query_string}"

    logger.debug(f"Built search URL for page {page}: {url}")
    return url


def sanitize_text(text, is_url=False):
    if not text:
        return ''
    if is_url:
        text = text.strip()
        if not text.startswith(('http://', 'https://')):
            text = 'https://' + text
        return text
    text = re.sub(r'<[^>]+>', '', text)
    text = re.sub(r'(\w)\.(\w)', r'\1. \2', text)
    text = re.sub(r'(\w)(\w)', r'\1 \2', text) if re.match(r'^\w+$', text) else text
    text = ' '.join(text.split())
    return text


def normalize_for_deduplication(text):
    if not text:
        return ''
    text = re.sub(r'[^\w\s]', '', text)
    text = re.sub(r'\s+', '', text)
    return text.lower()


def generate_id(combined):
    if not combined:
        return ''
    id_hash = hashlib.md5(combined.encode()).hexdigest()[:16]
    return id_hash


def split_paragraphs(text, max_length=200):
    if not text:
        return ''
    paragraphs = text.split('\n\n')
    result = []
    for para in paragraphs:
        para = para.strip()
        if not para:
            continue
        while len(para) > max_length:
            split_point = para.rfind(' ', 0, max_length)
            if split_point == -1:
                split_point = para.rfind('.', 0, max_length)
            if split_point == -1:
                split_point = max_length
            result.append(para[:split_point].strip())
            para = para[split_point:].strip()
        if para:
            result.append(para)
    return '\n\n'.join(result)


def create_wp_auth_headers():
    """Create WordPress authentication headers"""
    if not WP_USERNAME or not WP_APP_PASSWORD:
        raise ValueError("WP_USERNAME and WP_APP_PASSWORD are required for WordPress authentication")

    auth_string = f"{WP_USERNAME}:{WP_APP_PASSWORD}"
    auth = base64.b64encode(auth_string.encode()).decode()
    wp_headers = {
        "Authorization": f"Basic {auth}",
        "Content-Type": "application/json"
    }
    logger.debug("Created WordPress auth headers successfully")
    return wp_headers


def save_company_to_wordpress(index, company_data, wp_headers, licensed):
    if not WP_SAVE_COMPANY_URL:
        logger.error("WP_SAVE_COMPANY_URL not configured")
        return None, "WordPress company endpoint not configured"

    company_name = company_data.get("company_name", "")
    if not company_name:
        return None, "No company name"

    company_id = generate_id(company_name)
    post_data = {
        "company_id": company_id,
        "company_name": sanitize_text(company_name),
        "company_details": company_data.get("company_details", UNLICENSED_MESSAGE if not licensed else ""),
        "company_logo": sanitize_text(company_data.get("company_logo", ""), is_url=True),
        "company_website": sanitize_text(company_data.get("company_website_url", ""), is_url=True),
        "company_industry": sanitize_text(company_data.get("company_industry", "")),
        "company_founded": sanitize_text(company_data.get("company_founded", "")),
        "company_type": sanitize_text(company_data.get("company_type", "")),
        "company_address": sanitize_text(company_data.get("company_address", "")),
        "company_tagline": sanitize_text(company_data.get("company_details", "")),
        "company_twitter": "",
        "company_video": ""
    }

    try:
        response = requests.post(WP_SAVE_COMPANY_URL, json=post_data, headers=wp_headers, timeout=15)
        response.raise_for_status()
        post = response.json()
        if post.get('success'):
            logger.info(f"Successfully saved company {company_name}")
            return post.get("id"), post.get("message", "Company saved successfully")
        else:
            logger.warning(f"Company {company_name} save failed: {post.get('message')}")
            return None, post.get("message", "Company save failed")
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to save company {company_name}: {str(e)}")
        return None, f"Request failed: {str(e)}"


def save_article_to_wordpress(index, job_data, company_id, wp_headers, licensed):
    if not WP_SAVE_JOB_URL:
        logger.error("WP_SAVE_JOB_URL not configured")
        return None, "WordPress job endpoint not configured"

    job_title = job_data.get("job_title", "")
    if not job_title:
        return None, "No job title"

    company_name = job_data.get("company_name", "")
    job_id = generate_id(f"{job_title}_{company_name}")

    application = ''
    desc_app_info = job_data.get("description_application_info", "")
    if '@' in desc_app_info:
        application = desc_app_info
    elif job_data.get("resolved_application_url"):
        application = job_data.get("resolved_application_url")
    else:
        application = job_data.get("application_url", "")

    post_data = {
        "job_id": job_id,
        "job_title": sanitize_text(job_title),
        "job_description": job_data.get("job_description", UNLICENSED_MESSAGE if not licensed else ""),
        "job_type": sanitize_text(job_data.get("job_type", "")),
        "location": sanitize_text(job_data.get("location", COUNTRY or "Worldwide")),
        "job_url": sanitize_text(job_data.get("job_url", ""), is_url=True),
        "environment": sanitize_text(job_data.get("environment", "")),
        "job_salary": sanitize_text(job_data.get("job_salary", "")),
        "application": sanitize_text(application, is_url=('@' not in application)),
        "company_id": company_id,
        "company_name": sanitize_text(company_name),
        "company_website_url": sanitize_text(job_data.get("company_website_url", ""), is_url=True),
        "company_logo": sanitize_text(job_data.get("company_logo", ""), is_url=True),
        "company_details": job_data.get("company_details", UNLICENSED_MESSAGE if not licensed else ""),
        "company_address": job_data.get("company_address", UNLICENSED_MESSAGE if not licensed else ""),
        "company_industry": sanitize_text(job_data.get("company_industry", "")),
        "company_founded": sanitize_text(job_data.get("company_founded", "")),
        "company_twitter": "",
        "company_video": ""
    }

    try:
        response = requests.post(WP_SAVE_JOB_URL, json=post_data, headers=wp_headers, timeout=15)
        response.raise_for_status()
        post = response.json()
        if post.get('success'):
            logger.info(f"Successfully saved job {job_title}")
            return post.get("id"), post.get("message", "Job saved successfully")
        else:
            logger.warning(f"Job {job_title} save failed: {post.get('message')}")
            return None, post.get("message", "Job save failed")
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to save job {job_title}: {str(e)}")
        return None, f"Request failed: {str(e)}"


def load_processed_ids():
    processed_ids = set()
    try:
        if os.path.exists(PROCESSED_IDS_FILE):
            with open(PROCESSED_IDS_FILE, "r") as f:
                processed_ids = set(json.load(f))
            logger.info(f"Loaded {len(processed_ids)} processed job IDs")
    except Exception as e:
        logger.error(f"Failed to load processed IDs: {str(e)}")
    return processed_ids


def save_processed_ids(processed_ids):
    try:
        with open(PROCESSED_IDS_FILE, "w") as f:
            json.dump(list(processed_ids), f)
        logger.info(f"Saved {len(processed_ids)} job IDs")
    except Exception as e:
        logger.error(f"Failed to save processed IDs: {str(e)}")


def load_last_page():
    try:
        if os.path.exists(LAST_PAGE_FILE):
            with open(LAST_PAGE_FILE, "r") as f:
                return int(f.read().strip())
    except Exception as e:
        logger.error(f"Failed to load last page: {str(e)}")
    return 0


def save_last_page(page):
    try:
        with open(LAST_PAGE_FILE, "w") as f:
            f.write(str(page))
        logger.info(f"Saved last processed page: {page}")
    except Exception as e:
        logger.error(f"Failed to save last page: {str(e)}")


def append_job_to_json(job_dict):
    """Append a job dictionary to the JSON output file"""
    try:
        if not os.path.exists(JOBS_JSON_FILE):
            with open(JOBS_JSON_FILE, "w", encoding="utf-8") as f:
                json.dump([], f)
            logger.info(f"Created new JSON output file: {JOBS_JSON_FILE}")

        with open(JOBS_JSON_FILE, "r+", encoding="utf-8") as f:
            jobs_list = json.load(f)
            jobs_list.append(job_dict)
            f.seek(0)
            json.dump(jobs_list, f, indent=2, ensure_ascii=False)
            f.truncate()
        logger.debug(f"Appended job to {JOBS_JSON_FILE}")
    except Exception as e:
        logger.error(f"Failed to append job to JSON file: {e}")


def scrape_job_details(job_url, licensed, session):
    """Scrape detailed job information from LinkedIn job page"""
    logger.debug(f"scrape_job_details called with job_url={job_url}, licensed={licensed}")
    try:
        response = session.get(job_url, headers=headers, timeout=15)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, 'html.parser')

        # Job title
        job_title = soup.select_one("h1.top-card-layout__title")
        job_title = job_title.get_text().strip() if job_title else ''
        logger.info(f"Scraped Job Title: {job_title}")

        # Company logo
        company_logo_elem = soup.select_one("img.artdeco-entity-image.artdeco-entity-image--square-5")
        company_logo = company_logo_elem.get('src') if company_logo_elem and company_logo_elem.get('src') else ''
        if company_logo and 'media.licdn.com' in company_logo:
            company_logo = re.sub(r'\?.*$', '', company_logo)
            if not company_logo.lower().endswith(('.jpg', '.jpeg', '.png', '.gif')):
                company_logo = f"{company_logo}.jpg"
            try:
                logo_response = session.head(company_logo, headers=headers, timeout=5)
                content_type = logo_response.headers.get('content-type', '')
                if 'image' not in content_type.lower():
                    company_logo = ''
            except:
                company_logo = ''
        else:
            company_logo = '' if licensed else UNLICENSED_MESSAGE

        # Company name & URL
        company_name_elem = soup.select_one(".topcard__org-name-link")
        company_name = company_name_elem.get_text().strip() if company_name_elem else ''
        company_url = company_name_elem['href'] if company_name_elem and company_name_elem.get('href') else ''
        company_url = re.sub(r'\?.*$', '', company_url) if company_url else ''
        company_url = company_url if licensed else UNLICENSED_MESSAGE

        # Location
        location = soup.select_one(".topcard__flavor.topcard__flavor--bullet")
        location = location.get_text().strip() if location else 'Unknown'
        location_parts = [part.strip() for part in location.split(',') if part.strip()]
        location = ', '.join(dict.fromkeys(location_parts))

        # Environment
        environment = ''
        env_element = soup.select(".topcard__flavor--metadata")
        for elem in env_element:
            text = elem.get_text().strip().lower()
            if any(x in text for x in ['remote', 'hybrid', 'on-site']):
                environment = elem.get_text().strip()
                break
        environment = environment if licensed else UNLICENSED_MESSAGE

        # Job type
        job_type_elem = soup.select_one(".description__job-criteria-list > li:nth-child(2) > span")
        job_type = job_type_elem.get_text().strip() if job_type_elem else ''
        job_type = FRENCH_TO_ENGLISH_JOB_TYPE.get(job_type, job_type)

        # Level, Functions, Industries
        level = soup.select_one(".description__job-criteria-list > li:nth-child(1) > span")
        level = level.get_text().strip() if level else ''
        level = level if licensed else UNLICENSED_MESSAGE

        job_functions = soup.select_one(".description__job-criteria-list > li:nth-child(3) > span")
        job_functions = job_functions.get_text().strip() if job_functions else ''
        job_functions = job_functions if licensed else UNLICENSED_MESSAGE

        industries = soup.select_one(".description__job-criteria-list > li:nth-child(4) > span")
        industries = industries.get_text().strip() if industries else ''
        industries = industries if licensed else UNLICENSED_MESSAGE

        # Job description
        job_description = ''
        description_container = soup.select_one(".show-more-less-html__markup")
        if description_container:
            raw_text = description_container.get_text(separator='\n').strip()
            unwanted_phrases = ["Never Miss a Job Update Again", "Don't Keep! Kindly Share:", "We have started building our professional LinkedIn page"]
            paragraphs = [para.strip() for para in raw_text.split('\n\n') if para.strip()]
            filtered_paragraphs = [p for p in paragraphs if not any(phrase.lower() in p.lower() for phrase in unwanted_phrases)]
            seen = set()
            unique_paragraphs = []
            for para in filtered_paragraphs:
                para = sanitize_text(para)
                norm = normalize_for_deduplication(para)
                if norm and norm not in seen:
                    unique_paragraphs.append(para)
                    seen.add(norm)
            job_description = '\n\n'.join(unique_paragraphs)
            job_description = re.sub(r'(?i)(?:\s*Show\s+more\s*$|\s*Show\s+less\s*$)', '', job_description, flags=re.MULTILINE).strip()
            job_description = split_paragraphs(job_description, max_length=200)
        job_description = job_description if licensed else UNLICENSED_MESSAGE

        # Application info
        description_application_info = ''
        if job_description and job_description != UNLICENSED_MESSAGE:
            emails = re.findall(r'[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}', job_description)
            if emails:
                description_application_info = emails[0]

        application_url = ''
        application_anchor = soup.select_one("#teriary-cta-container > div > a")
        application_url = application_anchor['href'] if application_anchor and application_anchor.get('href') else ''

        resolved_application_url = ''
        if application_url:
            try:
                time.sleep(5)
                resp_app = session.get(application_url, headers=headers, timeout=15, allow_redirects=True)
                resolved_application_url = resp_app.url
            except:
                resolved_application_url = application_url

        # Company details (only if licensed)
        company_details = UNLICENSED_MESSAGE
        company_website_url = UNLICENSED_MESSAGE
        company_industry = UNLICENSED_MESSAGE
        company_address = UNLICENSED_MESSAGE
        company_founded = UNLICENSED_MESSAGE
        company_type = UNLICENSED_MESSAGE

        if licensed and company_url and company_url != UNLICENSED_MESSAGE:
            try:
                company_response = session.get(company_url, headers=headers, timeout=15)
                company_response.raise_for_status()
                company_soup = BeautifulSoup(company_response.text, 'html.parser')

                company_details_elem = company_soup.select_one("p[data-test-id='about-us__description']")
                company_details = company_details_elem.get_text().strip() if company_details_elem else ''

                website_div = company_soup.select_one("div[data-test-id='about-us__website']")
                website_anchor = website_div.select_one("dd a") if website_div else None
                company_website_url = website_anchor['href'] if website_anchor else ''

                if 'linkedin.com/redir/redirect' in company_website_url:
                    parsed = urlparse(company_website_url)
                    qs = parse_qs(parsed.query)
                    if 'url' in qs:
                        company_website_url = unquote(qs['url'][0])

                def get_detail(label):
                    div = company_soup.select_one(f"div[data-test-id='about-us__{label.lower()}']")
                    if div:
                        dd = div.select_one("dd")
                        return dd.get_text().strip() if dd else ''
                    return ''

                company_industry = get_detail("industry")
                company_founded = get_detail("foundedOn")
                company_type = get_detail("organizationType")

                primary_li = company_soup.select_one("li span.tag-sm.tag-enabled")
                if primary_li:
                    addr_div = primary_li.find_next_sibling("div")
                    company_address = addr_div.get_text(separator=', ').strip() if addr_div else company_address
                else:
                    company_address = get_detail("headquarters")

            except Exception as e:
                logger.error(f"Error fetching company page: {e}")

        # Return structured data
        row = [
            job_title, company_logo, company_name, company_url, location,
            environment, job_type, level, job_functions, industries,
            job_description, job_url, company_details, company_website_url,
            company_industry, "", "", company_type, company_founded, "", company_address,
            application_url, description_application_info, "", "", resolved_application_url, resolved_application_url
        ]
        return row

    except Exception as e:
        logger.error(f"Error in scrape_job_details for {job_url}: {str(e)}", exc_info=True)
        return None


def crawl(wp_headers, processed_ids, licensed):
    """Main crawling function"""
    logger.info(f"Starting crawl for country={COUNTRY}, keyword={KEYWORD or 'ALL JOBS'}, licensed={licensed}")

    success_count = 0
    failure_count = 0
    total_jobs = 0
    start_page = load_last_page()
    pages_to_scrape = 100

    session = requests.Session()
    retries = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
    session.mount('https://', HTTPAdapter(max_retries=retries))

    for i in range(start_page, start_page + pages_to_scrape):
        url = build_search_url(i)
        logger.info(f"Fetching page {i}: {url}")
        time.sleep(random.uniform(3, 7))

        try:
            response = session.get(url, headers=headers, timeout=20)
            response.raise_for_status()

            if "login" in response.url.lower() or "challenge" in response.url.lower():
                logger.error("Login or CAPTCHA detected, stopping crawl")
                break

            soup = BeautifulSoup(response.text, 'html.parser')
            job_list = soup.select("ul.jobs-search__results-list li a")
            urls = [a['href'] for a in job_list if a.get('href') and 'jobs/view' in a['href']]

            logger.info(f"Found {len(urls)} job URLs on page {i}")

            if not urls:
                logger.warning(f"No jobs found on page {i}, possibly end of results")
                break

            for index, job_url in enumerate(urls):
                logger.info(f"Processing job {index + 1}/{len(urls)}: {job_url}")

                job_data = scrape_job_details(job_url, licensed, session)
                if not job_data:
                    failure_count += 1
                    continue

                job_dict = dict(zip([
                    "job_title", "company_logo", "company_name", "company_url", "location",
                    "environment", "job_type", "level", "job_functions", "industries",
                    "job_description", "job_url", "company_details", "company_website_url",
                    "company_industry", "company_size", "company_headquarters", "company_type",
                    "company_founded", "company_specialties", "company_address", "application_url",
                    "description_application_info", "resolved_application_info", "final_application_email",
                    "final_application_url", "resolved_application_url"
                ], job_data))
                job_dict["job_salary"] = ""

                job_title = job_dict.get("job_title", "")
                company_name = job_dict.get("company_name", "")

                if not job_title or not company_name:
                    logger.warning(f"Skipping job with missing title or company")
                    failure_count += 1
                    continue

                job_id = generate_id(f"{job_title}_{company_name}")

                if job_id in processed_ids:
                    logger.info(f"Skipping already processed job: {job_id}")
                    total_jobs += 1
                    continue

                total_jobs += 1

                # Save company
                company_id, company_msg = save_company_to_wordpress(index, job_dict, wp_headers, licensed)
                if not company_id:
                    logger.error(f"Failed to save company: {company_msg}")
                    failure_count += 1
                    continue

                # Save job
                job_post_id, job_msg = save_article_to_wordpress(index, job_dict, company_id, wp_headers, licensed)

                if job_post_id:
                    processed_ids.add(job_id)
                    success_count += 1
                    emoji = "unlocked" if licensed else "locked"
                    print(f"{emoji} Saved: {job_title} at {company_name}")

                    # APPEND TO JSON FILE
                    append_job_to_json(job_dict)

                else:
                    failure_count += 1
                    print(f"Failed: {job_title} at {company_name} - {job_msg}")

                time.sleep(random.uniform(2, 5))

            save_last_page(i + 1)

        except Exception as e:
            logger.error(f"Error processing page {i}: {str(e)}")
            failure_count += 1
            continue

    save_processed_ids(processed_ids)

    logger.info(f"Crawl completed: Total={total_jobs}, Success={success_count}, Failed={failure_count}")
    print(f"\n=== SUMMARY ===")
    print(f"Total jobs processed: {total_jobs}")
    print(f"Successfully saved: {success_count}")
    print(f"Failed: {failure_count}")
    print(f"License status: {'FULL ACCESS' if licensed else 'BASIC ACCESS ONLY'}")


def main():
    """Main execution function"""
    try:
        logger.info("Starting LinkedIn Job Fetcher")
        print("Starting LinkedIn Job Fetcher...")
        print(f"Country: {COUNTRY}")
        print(f"Keyword: {KEYWORD or 'ALL JOBS'}")

        validate_environment()
        licensed = get_license_status()
        wp_headers = create_wp_auth_headers()
        processed_ids = load_processed_ids()
        print(f"Found {len(processed_ids)} previously processed jobs")

        # Initialize JSON file
        if not os.path.exists(JOBS_JSON_FILE):
            with open(JOBS_JSON_FILE, "w", encoding="utf-8") as f:
                json.dump([], f)
            logger.info(f"Created JSON output file: {JOBS_JSON_FILE}")

        crawl(wp_headers, processed_ids, licensed)

        print("Job fetcher completed!")
        logger.info("Job fetcher completed successfully")

    except ValueError as ve:
        logger.error(f"Configuration error: {str(ve)}")
        print(f"Configuration error: {str(ve)}")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Fatal error: {str(e)}", exc_info=True)
        print(f"Fatal error: {str(e)}")
        sys.exit(1)


if __name__ == "__main__":
    main()


import requests
import pandas as pd
import pymysql
import logging
import os
import math

from dotenv import load_dotenv
from datetime import datetime


# ==========================================
# 1. CONFIGURATION
# ==========================================

load_dotenv()

API_URL = "https://randomuser.me/api/"

API_SEED = os.getenv("API_SEED", "employee_etl_2026")

TARGET_TOTAL = int(os.getenv("TARGET_TOTAL", 10000))
PAGE_SIZE = int(os.getenv("PAGE_SIZE", 1000))

PIPELINE_NAME = "employee_etl"


# ==========================================
# 2. LOGGING CONFIGURATION
# ==========================================

logging.basicConfig(
    level=logging.INFO,

    format=(
        "%(asctime)s - "
        "%(levelname)s - "
        "%(message)s"
    ),

    handlers=[
        logging.FileHandler(
            "pipeline.log",
            encoding="utf-8"
        ),

        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)


# ==========================================
# 3. MYSQL CONNECTION
# ==========================================

def get_mysql_connection():

    return pymysql.connect(

        host=os.getenv("DB_HOST"),

        user=os.getenv("DB_USER"),

        password=os.getenv("DB_PASSWORD"),

        database=os.getenv("DB_NAME"),

        charset="utf8mb4",

        cursorclass=pymysql.cursors.DictCursor,

        autocommit=False
    )


# ==========================================
# 4. CREATE MYSQL TABLES
# ==========================================

def create_tables(conn):

    with conn.cursor() as cursor:

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS employees (

                emp_id VARCHAR(36) PRIMARY KEY,

                emp_name VARCHAR(150),

                emp_username VARCHAR(100),

                emp_email VARCHAR(150),

                city VARCHAR(100),

                street VARCHAR(150),

                phone VARCHAR(50),

                company_name VARCHAR(150),

                catchPhrase TEXT

            )
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS etl_checkpoint (

                pipeline_name VARCHAR(100),

                seed VARCHAR(100),

                last_successful_page INT DEFAULT 0,

                records_loaded INT DEFAULT 0,

                updated_at TIMESTAMP
                    DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP,

                PRIMARY KEY (pipeline_name, seed)

            )
        """)

    conn.commit()

    logger.info("MySQL tables verified successfully.")


# ==========================================
# 5. GET LAST SUCCESSFUL PAGE
# ==========================================

def get_last_page(conn):

    with conn.cursor() as cursor:

        cursor.execute("""

            SELECT last_successful_page

            FROM etl_checkpoint

            WHERE pipeline_name = %s

            AND seed = %s

        """, (PIPELINE_NAME, API_SEED))

        result = cursor.fetchone()

    if result:

        return result["last_successful_page"]

    return 0


# ==========================================
# 6. FETCH API DATA WITH RETRIES
# ==========================================

def fetch_api_data(page):

    params = {

        "results": PAGE_SIZE,

        "page": page,

        "seed": API_SEED,

        "nat": "in"

    }

    for attempt in range(1, 4):

        try:

            logger.info(
                f"Fetching API page {page}. "
                f"Attempt {attempt}/3"
            )

            response = requests.get(

                API_URL,

                params=params,

                timeout=60

            )

            response.raise_for_status()

            data = response.json()

            if "error" in data:

                raise ValueError(data["error"])

            records = data.get("results")

            if not isinstance(records, list):

                raise ValueError(
                    "Invalid API response structure."
                )

            if len(records) != PAGE_SIZE:

                raise ValueError(
                    f"Expected {PAGE_SIZE} records, "
                    f"received {len(records)}."
                )

            logger.info(
                f"Page {page} fetched successfully. "
                f"Records: {len(records)}"
            )

            return records

        except (
            requests.exceptions.RequestException,
            ValueError
        ) as e:

            logger.warning(
                f"Page {page} failed on attempt "
                f"{attempt}: {e}"
            )

    logger.error(
        f"Page {page} failed after 3 attempts."
    )

    raise RuntimeError(
        f"Unable to fetch API page {page}"
    )


# ==========================================
# 7. TRANSFORM API DATA
# ==========================================


def transform_data(data):

    employees = []

    for employee in data:

        record = {

            "emp_id":
                employee.get("login", {}).get("uuid"),

            "emp_name":
                (
                    employee.get("name", {}).get("first", "")
                    + " "
                    + employee.get("name", {}).get("last", "")
                ).strip(),

            "emp_username":
                employee.get("login", {}).get("username"),

            "emp_email":
                employee.get("email"),

            "city":
                employee.get("location", {}).get("city"),

            "street":
                employee.get("location", {})
                .get("street", {}).get("name"),

            "country":
                employee.get("location", {}).get("country"),

            "age":
                employee.get("dob", {}).get("age"),

            "phone":
                employee.get("phone"),

            "company_name": None,

            "catchphrase": None

        }

        employees.append(record)

    logger.info(
        f"Transformation completed. Records: {len(employees)}"
    )

    return employees



# ==========================================
# 8. CREATE DATAFRAME
# ==========================================

def create_dataframe(employees):

    df = pd.DataFrame(employees)

    logger.info(
        f"DataFrame created. Shape: {df.shape}"
    )

    return df


# ==========================================
# 9. CLEAN DATA
# ==========================================

def clean_data(df):

    df = df.drop_duplicates(
        subset=["emp_id"]
    )

    df = df.dropna(
        subset=["emp_id"]
    )

    string_columns = [

        "emp_name",
        "emp_username",
        "emp_email",
        "city",
        "street",
        "phone",
        "company_name",
        "catchPhrase"

    ]

    for col in string_columns:

        df[col] = df[col].apply(

            lambda value:
                value.strip()
                if isinstance(value, str)
                else value

        )

    logger.info(
        f"Data cleaning completed. "
        f"Final records: {len(df)}"
    )

    return df


# ==========================================
# 10. SAVE DATA + CHECKPOINT ATOMICALLY
# ==========================================

def save_to_mysql(df, conn, page):

    records = df.to_dict(orient="records")

    insert_query = """

        INSERT INTO employees (

            emp_id,
            emp_name,
            emp_username,
            emp_email,
            city,
            street,
            phone,
            country,
            age,
            company_name,
            catchPhrase

        )

        VALUES (

            %(emp_id)s,
            %(emp_name)s,
            %(emp_username)s,
            %(emp_email)s,
            %(city)s,
            %(street)s,
            %(phone)s,
            %(country)s,
            %(age)s,
            %(company_name)s,
            %(catchPhrase)s

        )

        ON DUPLICATE KEY UPDATE

            emp_name = VALUES(emp_name),

            emp_username = VALUES(emp_username),

            emp_email = VALUES(emp_email),

            city = VALUES(city),

            street = VALUES(street),

            phone = VALUES(phone),
            
            country = VALUES(country),
            
            age = VALUES(age),

            company_name = VALUES(company_name),

            catchPhrase = VALUES(catchPhrase)

    """

    try:

        with conn.cursor() as cursor:

            # Insert employee records

            cursor.executemany(
                insert_query,
                records
            )

            # Update checkpoint only after insertion

            cursor.execute("""

                INSERT INTO etl_checkpoint (

                    pipeline_name,
                    seed,
                    last_successful_page,
                    records_loaded

                )

                VALUES (%s, %s, %s, %s)

                ON DUPLICATE KEY UPDATE

                    last_successful_page =
                        VALUES(last_successful_page),

                    records_loaded =
                        records_loaded + VALUES(records_loaded)

            """, (

                PIPELINE_NAME,

                API_SEED,

                page,

                len(records)

            ))

        # Both operations commit together.

        conn.commit()

        logger.info(
            f"Page {page} saved successfully. "
            f"Records inserted/updated: {len(records)}"
        )

    except Exception:

        conn.rollback()

        logger.exception(
            f"MySQL insertion failed for page {page}"
        )

        raise


# ==========================================
# 11. MAIN ETL PIPELINE
# ==========================================

def main():

    conn = None

    try:

        logger.info("=" * 50)

        logger.info("EMPLOYEE ETL PIPELINE STARTED")

        logger.info("=" * 50)

        if TARGET_TOTAL <= 0:

            raise ValueError(
                "TARGET_TOTAL must be greater than zero."
            )

        if not 1 <= PAGE_SIZE <= 5000:

            raise ValueError(
                "PAGE_SIZE must be between 1 and 5000."
            )

        if TARGET_TOTAL % PAGE_SIZE != 0:

            raise ValueError(
                "For this pipeline, TARGET_TOTAL "
                "must be divisible by PAGE_SIZE."
            )

        total_pages = math.ceil(
            TARGET_TOTAL / PAGE_SIZE
        )

        conn = get_mysql_connection()

        logger.info("MySQL connected successfully.")

        create_tables(conn)

        last_page = get_last_page(conn)

        logger.info(
            f"Last successfully loaded page: {last_page}"
        )

        if last_page >= total_pages:

            logger.info(
                "All requested pages are already loaded. "
                "No new API requests required."
            )

            return

        # Start from the next unprocessed page.

        for page in range(
            last_page + 1,
            total_pages + 1
        ):

            try:

                # EXTRACT

                data = fetch_api_data(page)

                # TRANSFORM

                employees = transform_data(data)

                # CREATE DATAFRAME

                df = create_dataframe(employees)

                # CLEAN

                df = clean_data(df)

                if df.empty:

                    raise ValueError(
                        f"Page {page} has no valid records."
                    )

                # LOAD + SAVE CHECKPOINT

                save_to_mysql(
                    df,
                    conn,
                    page
                )

            except Exception:

                logger.exception(
                    f"Pipeline stopped at page {page}. "
                    "Previously committed pages are safe."
                )

                break

        logger.info(
            "ETL pipeline execution completed."
        )

    except Exception:

        logger.exception(
            "ETL pipeline encountered a fatal error."
        )

    finally:

        if conn:

            conn.close()

            logger.info(
                "MySQL connection closed."
            )


# ==========================================
# 12. EXECUTION
# ==========================================

if __name__ == "__main__":

    main()


from pathlib import Path
import os

import psycopg2
from dotenv import load_dotenv


# Project root directory
ROOT = Path(__file__).resolve().parents[1]

# Load database configuration
load_dotenv(ROOT / ".env", override=True)


def get_connection():
    """
    Create and return a PostgreSQL database connection.
    """

    conn = psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "retail_db"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD")
    )

    return conn


if __name__ == "__main__":

    try:
        conn = get_connection()

        cur = conn.cursor()

        cur.execute("""
            SELECT
                current_database(),
                current_user,
                version();
        """)

        result = cur.fetchone()

        print("PostgreSQL connection successful!")
        print("Database:", result[0])
        print("User:", result[1])
        print("Version:", result[2])

        cur.close()
        conn.close()

    except Exception as error:
        print("Database connection failed!")
        print(error)

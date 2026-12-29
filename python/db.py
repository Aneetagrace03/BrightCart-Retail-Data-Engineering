
from pathlib import Path
import os

import psycopg2
from dotenv import load_dotenv


# ============================================================
# PROJECT CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parents[1]

ENV_FILE = ROOT / ".env"

# Load environment variables
load_dotenv(ENV_FILE, override=True)


# ============================================================
# DATABASE CONNECTION
# ============================================================

def get_connection():
    """
    Create and return a PostgreSQL database connection.
    """

    required_variables = [
        "DB_HOST",
        "DB_PORT",
        "DB_NAME",
        "DB_USER",
        "DB_PASSWORD"
    ]

    missing_variables = [
        variable
        for variable in required_variables
        if not os.getenv(variable)
    ]

    if missing_variables:
        raise ValueError(
            "Missing database configuration in .env: "
            + ", ".join(missing_variables)
        )

    try:
        conn = psycopg2.connect(
            host=os.getenv("DB_HOST"),
            port=os.getenv("DB_PORT"),
            dbname=os.getenv("DB_NAME"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"),
            connect_timeout=10
        )

        return conn

    except psycopg2.Error as error:
        raise ConnectionError(
            f"PostgreSQL connection failed: {error}"
        ) from error


# ============================================================
# CONNECTION TEST
# ============================================================

if __name__ == "__main__":

    conn = None
    cur = None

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

        print("\nPostgreSQL connection successful!")
        print("Database:", result[0])
        print("User:", result[1])
        print("Version:", result[2])

    except Exception as error:
        print("\nDatabase connection failed!")
        print("Reason:", error)

    finally:
        if cur is not None:
            cur.close()

        if conn is not None:
            conn.close()

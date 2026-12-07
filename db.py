import os

import psycopg2
import psycopg2.errors

from settings import DATABASE_URL

SCHEMA_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schema.sql")


def get_connection():
    # Opening a connection that saves each insert straight away
    connection = psycopg2.connect(DATABASE_URL)
    connection.autocommit = True
    return connection


def create_tables():
    # Creating the three tables if they do not exist yet
    with open(SCHEMA_FILE) as file:
        schema = file.read()
    connection = get_connection()
    cursor = connection.cursor()
    try:
        cursor.execute(schema)
    except psycopg2.errors.UniqueViolation:
        # Another script created the same tables at the same moment
        print("Tables were created by another script, carrying on")
    cursor.close()
    connection.close()

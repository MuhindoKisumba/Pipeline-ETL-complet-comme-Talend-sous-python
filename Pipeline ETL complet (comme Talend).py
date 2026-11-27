############################################################
# ENTERPRISE ETL PIPELINE (LIKE TALEND)
############################################################

import pandas as pd
import numpy as np
import os
import json
import logging
from datetime import datetime

# DB CONNECTORS
import pyodbc
import psycopg2
import mysql.connector

############################################################
# CONFIGURATION
############################################################

class Config:

    SOURCE_TYPE = "csv"  # csv | sqlserver | postgres | mysql

    SOURCE = {
        "file_path": "data.csv",
        "host": "localhost",
        "database": "testdb",
        "user": "root",
        "password": "password"
    }

    TARGET = {
        "type": "postgres",
        "host": "localhost",
        "database": "warehouse",
        "user": "postgres",
        "password": "password"
    }

    OUTPUT_DIR = "etl_output"
    LOG_FILE = "etl.log"

############################################################
# LOGGING
############################################################

logging.basicConfig(
    filename=Config.LOG_FILE,
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

############################################################
# EXTRACT
############################################################

class Extract:

    @staticmethod
    def from_csv(path):
        logging.info("Extracting from CSV")
        return pd.read_csv(path)

    @staticmethod
    def from_sqlserver(cfg):
        conn = pyodbc.connect(
            f"DRIVER={{ODBC Driver 17 for SQL Server}};"
            f"SERVER={cfg['host']};DATABASE={cfg['database']};"
            f"UID={cfg['user']};PWD={cfg['password']}"
        )
        return pd.read_sql("SELECT * FROM source_table", conn)

    @staticmethod
    def from_postgres(cfg):
        conn = psycopg2.connect(**cfg)
        return pd.read_sql("SELECT * FROM source_table", conn)

    @staticmethod
    def from_mysql(cfg):
        conn = mysql.connector.connect(**cfg)
        return pd.read_sql("SELECT * FROM source_table", conn)

############################################################
# TRANSFORM
############################################################

class Transform:

    @staticmethod
    def clean(df):

        logging.info("Cleaning data")

        df = df.drop_duplicates()

        for col in df.columns:
            if df[col].dtype == "object":
                df[col].fillna("UNKNOWN", inplace=True)
            else:
                df[col].fillna(df[col].mean(), inplace=True)

        return df

    @staticmethod
    def enrich(df):

        logging.info("Enriching data")

        df["load_date"] = datetime.now()

        if "salary" in df.columns:
            df["salary_category"] = pd.cut(
                df["salary"],
                bins=[0, 30000, 70000, 150000],
                labels=["LOW", "MEDIUM", "HIGH"]
            )

        return df

    @staticmethod
    def normalize(df):

        logging.info("Normalizing data")

        numeric = df.select_dtypes(include=np.number)

        for col in numeric.columns:
            df[col] = (df[col] - df[col].min()) / (df[col].max() - df[col].min())

        return df

############################################################
# LOAD
############################################################

class Load:

    @staticmethod
    def to_postgres(df, cfg, table="target_table"):

        conn = psycopg2.connect(**cfg)
        cursor = conn.cursor()

        for _, row in df.iterrows():

            cols = ",".join(df.columns)
            vals = ",".join(["%s"] * len(row))

            query = f"INSERT INTO {table} ({cols}) VALUES ({vals})"

            cursor.execute(query, tuple(row))

        conn.commit()
        conn.close()

        logging.info("Loaded into PostgreSQL")

    @staticmethod
    def to_csv(df):

        path = os.path.join(Config.OUTPUT_DIR, "output.csv")
        df.to_csv(path, index=False)

        logging.info("Saved CSV output")

############################################################
# VALIDATION
############################################################

class Validation:

    @staticmethod
    def check_nulls(df):

        nulls = df.isnull().sum().sum()

        if nulls > 0:
            logging.warning(f"Null values detected: {nulls}")

    @staticmethod
    def check_schema(df):

        if len(df.columns) < 2:
            raise Exception("Invalid dataset")

############################################################
# ORCHESTRATOR
############################################################

class ETLPipeline:

    def __init__(self):

        if not os.path.exists(Config.OUTPUT_DIR):
            os.makedirs(Config.OUTPUT_DIR)

    def extract(self):

        if Config.SOURCE_TYPE == "csv":
            return Extract.from_csv(Config.SOURCE["file_path"])

        elif Config.SOURCE_TYPE == "sqlserver":
            return Extract.from_sqlserver(Config.SOURCE)

        elif Config.SOURCE_TYPE == "postgres":
            return Extract.from_postgres(Config.SOURCE)

        elif Config.SOURCE_TYPE == "mysql":
            return Extract.from_mysql(Config.SOURCE)

    def transform(self, df):

        df = Transform.clean(df)
        df = Transform.enrich(df)
        df = Transform.normalize(df)

        return df

    def load(self, df):

        if Config.TARGET["type"] == "postgres":
            Load.to_postgres(df, Config.TARGET)

        else:
            Load.to_csv(df)

    def run(self):

        logging.info("ETL START")

        df = self.extract()

        Validation.check_schema(df)

        df = self.transform(df)

        Validation.check_nulls(df)

        self.load(df)

        logging.info("ETL FINISHED")

############################################################
# SCHEDULER (BATCH AUTOMATION)
############################################################

if __name__ == "__main__":

    pipeline = ETLPipeline()
    pipeline.run()

############################################################
# END ETL
############################################################

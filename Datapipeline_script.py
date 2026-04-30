mport requests
import pandas as pd
from dotenv import load_dotenv
import os
import requests
from sqlalchemy import create_engine
import psycopg2
import time
import logging #help to track what is going on in the pipeline
###set up login
##info, debug, warning, error

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s'
)
logger = logging.getlogger(__name__)
##database configuration
load_dotenv()
API_KEY = os.getenv('API_KEY')
DB_USER = os.getenv('DB_USER')
DB_PASSWORD = os.getenv('DB_PASSWORD')
DB_HOST = os.getenv('DB_HOST')
DB_PORT = os.getenv('DB_PORT')
DB_NAME = os.getenv('DB_NAME')

symbols = ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'TSLA ', 'META', 'ORCL', 'XOM']
###step 1: extract data
def extract(symbols: list) -> list:
    all_records = []
    for symbol in symbols:
        url = f"https://api.twelvedata.com/time_series?symbol={symbol}&interval=1min&apikey={API_KEY}&outputsize=20"
        try:
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            data = response.json()

            if data.get('status') != 'ok':
                raise ValueError(f"Error fetching data for {symbol}: {data.get('message', 'Unknown error')}")
            
            for record in data['values']:
                record['symbol'] = symbol

            all_records.extend(data['values'])
git            logger.info(f"extract done for {symbol}: extracted {len(data['values'])} rows ")
       
        except requests.exceptions.RequestException as e:
             logger.error(f"extract {symbol}: request failed" - {e}")
             raise
    logger.info(f"extract done for all symbols: extracted {len(all_records)} rows")
    return all_records


    ##step 2: transform data
def transform(all_records: list) -> pd.DataFrame:
    try:
        df = pd.DataFrame(all_records)
        
        df['datetime'] = pd.to_datetime(df['datetime'])

         df = df.astype({
            'open': 'float',
            'high': 'float',
            'low': 'float',
            'close': 'float',
            'volume': 'int'
            })
            logger.info(f"transform done: transformed {len(df)} rows")
            
            return df

    except Exception as e:
        logger.error(f"transform failed: {e}")
        raise
        ###step 3; load


df load(df: pd.DataFrame):
    try:
        db_url = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
        engine = create_engine(db_url)


        ##load dataframe into postgres database
        df.to_sql('stock prices_data', engine, if_exists='append', index=False)
        logger.info(f" loaded  done - {len(df)} rows loaded into the database")
    except Exception as e:
        logger.error(f"Failed to load data into the database: {e}")
        raise   

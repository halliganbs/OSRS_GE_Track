import os
import sys

import json
import pandas as pd

from random import choice
from argparse import ArgumentParser
from configparser import ConfigParser
from confluent_kafka import Producer

from datetime import datetime
from datetime import date
from datetime import timedelta

from scrapper import get_item_value
with open(os.path.join('data', 'supplies.json'), 'r') as f:
    DATA = json.load(f)

def get_latest_item_price(item_name):
    item_value = -1
    if item_name in DATA.keys():
        item_id = DATA[item_name]
        item_value = get_item_value(item_name, item_id)
    else:
        print('SOMETHING BROKE')
    return item_value

def get_today():
    return date.today()

def get_next_day_str(today):
    return get_date_from_string(today) + timedelta(days=1)

def get_date_from_string(expiration_date):
    return datetime.strptime(expiration_date, "%Y-%m-%d").date()

def get_string_from_date(expiration_date):
    return expiration_date.strftime('%Y-%m-%d')
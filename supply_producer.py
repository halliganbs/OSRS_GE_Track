import os
import sys

import json
import pandas as pd

from random import choice
import argparse
from argparse import ArgumentParser
from configparser import ConfigParser
from confluent_kafka import Producer

import time
from datetime import datetime
from datetime import date
from datetime import timedelta

from scrapper import get_item_value
with open(os.path.join('data', 'supplies.json'), 'r') as f:
    DATA = json.load(f)

def _readable_file(filepath:str):
    ''' Argparse FileType is deprecated
    found this replacement: https://runebook.dev/en/docs/python/library/argparse/argparse.FileType
    '''
    if filepath == '-':
        return filepath
    if not os.path.exists(filepath):
        raise argparse.ArgumentTypeError(f"File not found: {filepath}")
    if not os.access(filepath, os.R_OK):
        raise argparse.ArgumentTypeError(f"File not readable: {filepath}")
    return filepath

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

if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument('config_file', type=_readable_file)
    parser.add_argument('item', default='Shark') # the 'cheap' food
    args = parser.parse_args()

    config_parser = ConfigParser()
    config_parser.read_file(args.config_file)
    config = dict(config_parser['default'])

    item = args.item
    print("Item:", item)

    producer = Producer(config)

    def delivery_callback(err, msg):
        if err:
            print('ERROR: Message failed delivery: {}'.format(err))
        else:
            print("Produced event to topic {topic}: key = {key:12} value = {value:12}".format(
                topic=msg.topic(), key=msg.key().decode('utf-8'), value=msg.value().decode('utf-8')))

    count = 0
    while True:
        # sd = get_today()
        # ed = sd+timedelta(days=1)
        gp = get_latest_item_price(item_name=item)
        topic = item
        producer.produce(topic, str(gp), on_delivery=delivery_callback)
        producer.poll(10000)
        producer.flush()
        time.sleep(15)
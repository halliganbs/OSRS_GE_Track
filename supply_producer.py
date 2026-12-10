import os
import sys

import json
import pandas as pd

from random import choice
import argparse
from argparse import ArgumentParser, FileType
from configparser import ConfigParser
from confluent_kafka import Producer

import time
from datetime import datetime
from datetime import date
from datetime import timedelta

import logging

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


logger = logging.getLogger(__name__)

if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument('config_file',  type=FileType('r'))
    # parser.add_argument('item', default='Shark') # the 'cheap' food
    args = parser.parse_args()

    config_parser = ConfigParser()
    config_parser.read_file(args.config_file)
    config = dict(config_parser['default'])

    # item = args.item
    # print("Item:", item)

    logging.basicConfig(filename=os.path.join('logs', 'supply_producer.log'), level=logging.INFO)

    producer = Producer(config)

    def delivery_callback(err, msg):
        if err:
            print('ERROR: Message failed delivery: {}'.format(err))
        else:
            print("Produced event to topic {topic}: key = {key:12} value = {value:12}".format(
                topic=msg.topic(),  key=msg.key().decode('utf-8'), value=msg.value().decode('utf-8')))

    count = 0
    try:
        logger.info('Started supplier')
        while True:
            for item_c, item_dict in DATA.items():
                topic = item_c
                item_name = item_dict['name']
                item_id = item_dict['id']
                gp = get_item_value(item_name, item_id)
                key = f"{item_c}_{count}"
                producer.produce(topic, str(gp), key=key, on_delivery=delivery_callback)
                log = f"Produced: {topic} - item: {item_name} id: {item_id} gp: {gp}"
                logger.info(log)
                producer.poll(10000)
                producer.flush()
                time.sleep(5)
                count+=1
    except KeyboardInterrupt:
        logger.log("Keyboard Interrupt")
        pass
    finally:
        producer.close()
        logger.log("Supply Producer Closed")
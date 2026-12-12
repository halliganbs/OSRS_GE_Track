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

import copy

import logging
from scrapper import get_value
logger = logging.getLogger(__name__)
with open(os.path.join('data', 'boss.json'), 'r') as f:
    DATA = json.load(f)

with open(os.path.join('data', 'boss_producer.json'), 'r') as f:
    bosses = json.load(f)

if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument('config_file',  type=FileType('r'))
    parser.add_argument('--boss', default='Scurrius', nargs=1, 
                        choices=list(bosses.keys()), 
                        help=f"Name of boss")
    args = parser.parse_args()
    config_parser = ConfigParser()
    config_parser.read_file(args.config_file)
    config = dict(config_parser['default'])

    boss = copy.deepcopy(bosses[args.boss[0]])

    producer = Producer(config)
    logging.basicConfig(filename=os.path.join('logs', 'boss_producer.log'), level=logging.INFO)

    def delivery_callback(err, msg):
            if err:
                print('ERROR: Message failed delivery: {}'.format(err))
            else:
                print("Produced event to topic {topic}: key = {key:12} value = {value:12}".format(
                    topic=msg.topic(),  key=msg.key().decode('utf-8'), value=msg.value().decode('utf-8')))

    try:
         logger.info('Started Boss Producer')
         topic = args.boss[0]
         while True:
              for item_id, item_link in boss.items():
                   gp = get_value(item_link)
                   now = date.today()
                   producer.produce(topic, str(gp), key=str(item_id), on_delivery=delivery_callback)
                   log = f"Produced: {topic} - item id: {item_id} value: {gp}"
                   logger.info(log)
                   producer.poll(10000)
                   producer.flush()
                   time.sleep(5)
    except KeyboardInterrupt:
         logger.log("Keyboard Interrupt")
         pass
    finally:
         producer.close()
         logger.log("Boss Producer Closed")
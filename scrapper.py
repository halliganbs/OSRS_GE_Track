import requests
from bs4 import BeautifulSoup
import pandas as pd
from osrsbox import items_api
import json

items = items_api.load()
headers = {"User-Agent":"GE tracker - @AmishTomato on Discord",
           "From":"halliganbs@msoe.edu"}

def get_item_value(item_name, item_id):
    """
    gets an item's current price
    """
    item_name = item_name.replace(" ", "+")
    get_url = f"https://secure.runescape.com/m=itemdb_oldschool/{item_name}/viewitem?obj={item_id}"
    resp = requests.get(get_url, headers=headers)
    campbles = BeautifulSoup(resp.text, "html.parser")
    noodle = campbles.find('div', {'class':'stats'})
    item_value = int(noodle.find('h3').find('span').contents[0].split()[0].replace(',', ""))
    return item_value

def get_gphr(boss, boss_link):
    """
    gets selectted boss's gp/hr
    """
    link = boss_link[boss]
    response = requests.get(link, headers=headers)
    soup = BeautifulSoup(response.text, "html.parser")
    gphr = int(soup.find("span", {"class":"coins coins-pos"}).contents[0].replace(',', ""))
    return gphr
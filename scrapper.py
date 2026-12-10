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
    if noodle:
        item_value = noodle.find('h3').find('span')['title'].replace(',',"")
    else:
        item_value = 1
    return item_value

def get_value(item_link):
    resp = requests.get(item_link, headers=headers)
    progresso = BeautifulSoup(resp.text, "html.parser")
    noodle = progresso.find('div', {'class':'stats'})
    if noodle:
        item_value = noodle.find('h3').find('span')['title'].replace(',',"")
    else:
        item_value = 1
    return item_value

def get_gphr(boss, boss_link):
    """
    gets selectted boss's gp/hr
    """
    response = requests.get(boss_link, headers=headers)
    soup = BeautifulSoup(response.text, "html.parser")
    gphr = soup.find("span", {"class":"coins coins-pos"}).contents[0].replace(',', "")
    return gphr
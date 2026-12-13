# OSRS_GE_Track
OSRS GE Price  and Gold/hr tracker


Note: Currently only the boss "Scurrius" has data populated for it's drop table

## Running

`docker compose up -d`

### Producers

**Boss Producer**: `python boss_producer.py getting_started.ini --boss Scurrius`

**Supplies Producer:** `python supply_producer.py getting_started.ini`

### App

`python app.py`


## Using

- Navigate to the local url
- Select the quantities for each piece of supply
- Select the boss
- press the start button
- After a kill add to the quantities for the boss drop and press the update button
- Repeat until done
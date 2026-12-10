import json
import os
import threading
from collections import deque
from configparser import ConfigParser
from datetime import datetime

import plotly.graph_objects as go
from confluent_kafka import Consumer, KafkaError, OFFSET_BEGINNING
from dash import Dash, html, dcc, callback, Output, Input, State, ALL

from scrapper import get_gphr

MAX_POINTS = 300
MIN_ELAPSED_S = 60   # damps the GP/hr spike right after Start


def convert(val):
    if 'k' in val:
        nums = val.split('k')[0]
        out = float(nums)*1e3
    else:
        out = float(val)
    return out

def load_json(name):
    with open(os.path.join("data", name), "r") as f:
        return json.load(f)


boss_loot_id = load_json("boss_loot_id.json")    # {boss: {item_name: item_id}}
boss_links = load_json("boss_name.json")         # {boss: wiki link}
supplies = load_json("supplies_name.json")       # {name: {"id": item_id, "code": topic}}
code_to_supply = {v["code"]: k for k, v in supplies.items()}

parser = ConfigParser()
with open("getting_started.ini", "r") as f:
    parser.read_file(f)
KAFKA_CONF = dict(parser["default"])
KAFKA_CONF.update(parser["consumer"])


class Run:
    """One run: latest Kafka prices, plot buffers, stop flag."""

    def __init__(self):
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.start_time = None
        self.gpph = None
        self.loot_prices = {}      # {item_name: latest price from Kafka}
        self.supply_prices = {}
        self.loot_total = 0
        self.supply_total = 0
        self.x = deque(maxlen=MAX_POINTS)
        self.series = {k: deque(maxlen=MAX_POINTS) for k in ("Boss loot", "Supplies", "Net")}

    def set_price(self, kind, name, price):
        with self.lock:
            (self.loot_prices if kind == "loot" else self.supply_prices)[name] = price

    def update(self, loot_qty, supply_qty):
        """Multiply user quantities by the latest prices; add a plot point.
        Returns the names that have no price yet."""
        with self.lock:
            missing = [n for n in loot_qty if n not in self.loot_prices]
            missing += [n for n in supply_qty if n not in self.supply_prices]
            self.loot_total = sum(q * self.loot_prices.get(n, 0) for n, q in loot_qty.items())
            self.supply_total = sum(q * self.supply_prices.get(n, 0) for n, q in supply_qty.items())

            now = datetime.now()
            # hrs = max((now - self.start_time).total_seconds(), MIN_ELAPSED_S) / 3600
            self.x.append(now)
            self.series["Boss loot"].append(self.loot_total) #  / hrs
            self.series["Supplies"].append(self.supply_total) #  / hrs
            # self.series["Net"].append((self.loot_total - self.supply_total) / hrs)
        return missing


run = Run()   # idle placeholder until Start is clicked


### CONSUMERS (prices only) ###
def reset_offset(consumer, partitions):
    for p in partitions:
        p.offset = OFFSET_BEGINNING   # replay so the latest price per item is picked up
    consumer.assign(partitions)


def consume(kind, topics, id_to_name, r):
    conf = dict(KAFKA_CONF)
    conf["group.id"] = f"{conf.get('group.id', 'osrs')}-{kind}-{int(r.start_time.timestamp())}"
    consumer = Consumer(conf)
    consumer.subscribe(topics, on_assign=reset_offset)
    try:
        while not r.stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print("Kafka error:", msg.error())
                continue
            try:
                price = convert(msg.value().decode("utf-8"))
                if kind == "loot":
                    key = msg.key().decode("utf-8")
                    name = id_to_name[key]
                else:
                    name = code_to_supply[msg.topic()]
                r.set_price(kind, name, price)
            except (ValueError, KeyError, AttributeError) as e:
                print(f"[{kind}] bad message:", e)
    finally:
        consumer.close()


### LAYOUT ###
app = Dash(__name__)

row_style = {"display": "flex", "justifyContent": "space-between",
             "alignItems": "center", "marginBottom": "8px", "gap": "12px"}
price_style = {"flex": "1", "textAlign": "right", "color": "#666"}

boss_names = list(boss_loot_id.keys())


def item_row(kind, name):
    return html.Div(style=row_style, children=[
        html.Span(name, style={"flex": "2"}),
        html.Span("–", id={"type": f"{kind}_price", "index": name}, style=price_style),
        dcc.Input(id={"type": f"{kind}_qty", "index": name}, type="number",
                  min=0, max=100000, step=1, value=0, style={"width": "80px"}),
    ])


app.layout = html.Div(
    style={"maxWidth": "900px", "margin": "40px auto", "fontFamily": "sans-serif"},
    children=[
        html.H1("OSRS GE Supplies Checker"),

        html.H3("1. Supplies used"),
        html.Div(style={"maxWidth": "450px"}, children=[item_row("supply", n) for n in supplies]),

        html.H3("2. Select boss"),
        dcc.Dropdown(boss_names, "Scurrius" if "Scurrius" in boss_names else None,
                     id="boss", clearable=False, style={"maxWidth": "400px"}),

        html.H3("3. Loot received"),
        html.Div(id="loot_inputs", style={"maxWidth": "450px"}),

        html.Br(),
        html.Button("Start", id="start", n_clicks=0),
        html.Button("Update sums", id="update", n_clicks=0, style={"marginLeft": "8px"}),
        html.Span(id="status", style={"marginLeft": "12px"}),

        html.H3("Live Gold Tracking"),
        dcc.Graph(id="live-graph"),
        html.Div(id="totals"),
        dcc.Interval(id="tick", interval=1000, n_intervals=0),
    ],
)


### CALLBACKS ###
@callback(Output("loot_inputs", "children"), Input("boss", "value"))
def render_loot_rows(boss):
    if not boss:
        return "Select a boss."
    return [item_row("loot", n) for n in boss_loot_id[boss]]


@callback(
    Output("status", "children", allow_duplicate=True),
    Input("start", "n_clicks"),
    State("boss", "value"),
    prevent_initial_call=True,
)
def start_run(_, boss):
    global run
    if not boss:
        return "Pick a boss first."

    run.stop.set()                      # stop the previous run's consumers
    new = Run()
    new.start_time = datetime.now()
    new.gpph = get_gphr(boss, boss_links[boss])
    run = new

    id_to_name = {str(v): k for k, v in boss_loot_id[boss].items()}
    supply_topics = [v["code"] for v in supplies.values()]

    threading.Thread(target=consume, args=("loot", [boss], id_to_name, new), daemon=True).start()
    threading.Thread(target=consume, args=("supply", supply_topics, {}, new), daemon=True).start()
    return f"Running: {boss}"


@callback(
    Output("status", "children"),
    Input("update", "n_clicks"),
    State({"type": "loot_qty", "index": ALL}, "value"),
    State({"type": "loot_qty", "index": ALL}, "id"),
    State({"type": "supply_qty", "index": ALL}, "value"),
    State({"type": "supply_qty", "index": ALL}, "id"),
    prevent_initial_call=True,
)
def update_sums(_, l_vals, l_ids, s_vals, s_ids):
    if run.start_time is None:
        return "Click Start first."
    loot_qty = {i["index"]: v for i, v in zip(l_ids, l_vals) if v}
    supply_qty = {i["index"]: v for i, v in zip(s_ids, s_vals) if v}
    missing = run.update(loot_qty, supply_qty)
    msg = f"Loot: {run.loot_total:,.0f} gp | Supplies: {run.supply_total:,.0f} gp"
    if missing:
        msg += f" | no price yet: {', '.join(missing)}"
    return msg


# show the latest Kafka price next to each item
@callback(
    Output({"type": "loot_price", "index": ALL}, "children"),
    Input("tick", "n_intervals"),
    State({"type": "loot_price", "index": ALL}, "id"),
)
def show_loot_prices(_, ids):
    with run.lock:
        p = dict(run.loot_prices)
    return [f"{p[i['index']]:,.0f} gp" if i["index"] in p else "–" for i in ids]


@callback(
    Output({"type": "supply_price", "index": ALL}, "children"),
    Input("tick", "n_intervals"),
    State({"type": "supply_price", "index": ALL}, "id"),
)
def show_supply_prices(_, ids):
    with run.lock:
        p = dict(run.supply_prices)
    return [f"{p[i['index']]:,.0f} gp" if i["index"] in p else "–" for i in ids]


@callback(
    Output("live-graph", "figure"),
    Output("totals", "children"),
    Input("tick", "n_intervals"),
)
def update_graph(_):
    r = run
    with r.lock:
        x = list(r.x)
        data = {k: list(v) for k, v in r.series.items()}
        loot_total, supply_total = r.loot_total, r.supply_total

    fig = go.Figure()
    for name, y in data.items():
        fig.add_trace(go.Scatter(x=x, y=y, mode="lines+markers", name=name))
    if r.gpph:
        fig.add_hline(y=float(r.gpph), line_dash="dash", annotation_text="Wiki GP/hr")
    fig.update_layout(
        margin=dict(l=40, r=10, t=10, b=40),
        xaxis_title="Time",
        yaxis_title="GP / hr",
        legend=dict(orientation="h", y=1.1),
        uirevision="keep",
    )
    text = f"Loot: {loot_total:,.0f} gp | Supplies: {supply_total:,.0f} gp | Net: {loot_total - supply_total:,.0f} gp"
    return fig, text


if __name__ == "__main__":
    app.run(debug=True, use_reloader=False)
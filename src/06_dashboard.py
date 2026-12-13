import argparse, json, collections, time
import pandas as pd
import plotly.express as px
from dash import Dash, dcc, html, dash_table, Input, Output

p = argparse.ArgumentParser(description="NaijaShield dashboard")
p.add_argument("--data-dir", default="results", help="folder with the CSV results")
p.add_argument("--port", type=int, default=8050)
p.add_argument("--kafka", default="", help="broker, e.g. localhost:9092 (optional)")
args = p.parse_args()
D = args.data_dir.rstrip("/") + "/"

fam = pd.read_csv(D + "attack_by_family.csv")
sector = pd.read_csv(D + "sector_summary.csv")
city = pd.read_csv(D + "city_summary.csv")
hourly = pd.read_csv(D + "hourly_by_sector.csv")
daily = pd.read_csv(D + "daily_attacks.csv")
assets = pd.read_csv(D + "assets.csv")
metrics = pd.read_csv(D + "model_metrics.csv")
fi = pd.read_csv(D + "feature_importance.csv")
scal = pd.read_csv(D + "scalability.csv")

total, attacks = int(sector.flows.sum()), int(sector.attacks.sum())
top_sector = sector.sort_values("risk_points", ascending=False).sector.iloc[0]


def kpi(title, value):
    return html.Div([html.Div(title, style={"fontSize": 12, "color": "#555"}),
                     html.Div(value, style={"fontSize": 26, "fontWeight": "bold", "color": "#0B5D3B"})],
                    style={"padding": "10px 18px", "border": "1px solid #ddd", "borderRadius": 8})


figs = {
    "fam": px.bar(fam[fam.attack_family != "Benign"], x="attack_family", y="flows", title="Attack flows by family"),
    "sec": px.bar(sector, x="sector", y="attack_rate", color="risk_points", title="Attack rate by sector"),
    "hour": px.density_heatmap(hourly, x="hour_wat", y="sector", z="attacks", histfunc="sum",
                               title="Attacks by hour (WAT) and sector"),
    "day": px.bar(daily, x="event_date", y="flows", color="attack_family", title="Attack flows per day"),
    "map": px.scatter_geo(city, lat="lat", lon="lon", size="attacks", color="attack_rate",
                          hover_name="city", title="Attacks by city (simulated)"),
    "fi": px.bar(fi.sort_values("importance"), x="importance", y="feature", orientation="h",
                 title="Top features"),
    "etl": px.line(scal, x="rows", y="etl_seconds", markers=True, title="ETL time vs data size"),
    "thr": px.line(scal, x="rows", y="throughput_rows_s", markers=True, title="Throughput (rows/s)"),
}
figs["map"].update_geos(fitbounds="locations", showcountries=True)

app = Dash(__name__)
app.layout = html.Div([
    html.H2("NaijaShield: cyber-attack analytics for Nigerian infrastructure"),
    html.P("Asset registry is simulated. Timestamps are reconstructed from row order.", style={"color": "#777"}),
    dcc.Tabs([
        dcc.Tab(label="Overview", children=[
            html.Div([kpi("Flows analysed", f"{total:,}"), kpi("Attack flows", f"{attacks:,}"),
                      kpi("Attack rate", f"{attacks / total:.1%}"), kpi("Highest-risk sector", top_sector)],
                     style={"display": "flex", "gap": "12px", "margin": "12px 0", "flexWrap": "wrap"}),
            html.Div([dcc.Graph(figure=figs["fam"], style={"flex": "1 1 460px"}),
                      dcc.Graph(figure=figs["sec"], style={"flex": "1 1 460px"})],
                     style={"display": "flex", "flexWrap": "wrap"}),
            html.Div([dcc.Graph(figure=figs["hour"], style={"flex": "1 1 460px"}),
                      dcc.Graph(figure=figs["day"], style={"flex": "1 1 460px"})],
                     style={"display": "flex", "flexWrap": "wrap"}),
        ]),
        dcc.Tab(label="Nigeria map", children=[dcc.Graph(figure=figs["map"], style={"height": "650px"})]),
        dcc.Tab(label="Model performance", children=[
            dash_table.DataTable(data=metrics.round(4).to_dict("records"),
                                 columns=[{"name": c, "id": c} for c in metrics.columns],
                                 style_table={"overflowX": "auto"}),
            dcc.Graph(figure=figs["fi"])]),
        dcc.Tab(label="Scalability", children=[
            html.Div([dcc.Graph(figure=figs["etl"], style={"flex": "1 1 460px"}),
                      dcc.Graph(figure=figs["thr"], style={"flex": "1 1 460px"})],
                     style={"display": "flex", "flexWrap": "wrap"})]),
        dcc.Tab(label="Live stream", children=[
            dcc.Interval(id="tick", interval=2000), html.H4(id="live-count"),
            dash_table.DataTable(id="live-table", page_size=10)]),
    ]),
])

if args.kafka:
    from confluent_kafka import Consumer
    consumer = Consumer({"bootstrap.servers": args.kafka,
                         "group.id": f"dash-{int(time.time())}", "auto.offset.reset": "latest"})
    consumer.subscribe(["netflows-live"])
    live = collections.deque(maxlen=300)

    @app.callback(Output("live-table", "data"), Output("live-table", "columns"),
                  Output("live-count", "children"), Input("tick", "n_intervals"))
    def update_live(_):
        for m in consumer.consume(num_messages=500, timeout=0.5):
            if m.error() is None:
                live.append(json.loads(m.value()))
        if not live:
            return [], [], "Waiting for live events (is the producer running?)"
        df = (pd.DataFrame(list(live))
              .merge(assets[["asset_idx", "asset_id", "sector", "city"]], on="asset_idx", how="left")
              .sort_values("event_id", ascending=False))
        df["type"] = df["label"].where(df["label"] == "BENIGN", "ATTACK")
        shown = df[["emitted_at", "asset_id", "sector", "city", "label"]].head(50)
        msg = f"Last {len(df)} events | attack share {(df.type == 'ATTACK').mean():.0%}"
        return shown.to_dict("records"), [{"name": c, "id": c} for c in shown.columns], msg


if __name__ == "__main__":
    app.run(debug=False, port=args.port)

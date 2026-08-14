import os
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from google.cloud import bigquery
import json
from google.oauth2 import service_account

BQ_PROJECT = "hsl-transit-505305"
BQ_DATASET = "hsl_transit"

app = FastAPI()

creds_json = os.environ.get("GCP_CREDENTIALS_JSON")
if creds_json:
    creds_info = json.loads(creds_json)
    credentials = service_account.Credentials.from_service_account_info(creds_info)
    bq_client = bigquery.Client(credentials=credentials, project=credentials.project_id)
else:
    bq_client = bigquery.Client.from_service_account_json("gcp-credentials.json")

@app.get("/status")
def route_status():
    query = f"""
        SELECT route, transport_mode, window_start, window_end, update_count, avg_speed, avg_delay
        FROM `{BQ_PROJECT}.{BQ_DATASET}.route_window_stats`
        WHERE window_start > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE)
        ORDER BY window_start DESC
    """
    return [dict(row.items()) for row in bq_client.query(query).result()]

@app.get("/vehicles")
def vehicle_positions():
    query = f"""
        SELECT veh, route, transport_mode, lat, long, dl, spd, event_time
        FROM (
          SELECT *, ROW_NUMBER() OVER (PARTITION BY veh ORDER BY event_time DESC) AS rn
          FROM `{BQ_PROJECT}.{BQ_DATASET}.raw_vehicle_pings`
          WHERE event_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE)
            AND lat IS NOT NULL AND long IS NOT NULL
        )
        WHERE rn = 1
    """
    return [dict(row.items()) for row in bq_client.query(query).result()]

@app.get("/alerts")
def active_alerts():
    query = f"""
        SELECT DISTINCT route, transport_mode
        FROM `{BQ_PROJECT}.{BQ_DATASET}.route_alerts`
        WHERE window_start > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE)
    """
    return [dict(row.items()) for row in bq_client.query(query).result()]

@app.get("/", response_class=HTMLResponse)
def map_page():
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>HSL Live Transit Monitor</title>
        <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
        <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
        <style>
            body { margin: 0; font-family: Arial, sans-serif; }
            #header { padding: 12px 20px; background: #1a1a2e; color: white; }
            #header h1 { margin: 0; font-size: 20px; }
            #header p { margin: 4px 0 0; font-size: 13px; color: #cfcfe0; }
            #map { height: calc(100vh - 66px); }
            #legend {
                position: absolute; bottom: 20px; left: 10px; z-index: 1000;
                background: white; padding: 10px 14px; border-radius: 6px;
                box-shadow: 0 1px 5px rgba(0,0,0,0.4); font-size: 13px; line-height: 1.6;
            }
        </style>
    </head>
    <body>
        <div id="header">
            <h1>Helsinki Region Transport (HSL) Live Transit Monitor</h1>
            <p>Real-time vehicle positions across Helsinki, streamed through a Kafka + Spark pipeline. Red markers are on routes currently flagged as running significantly behind schedule.</p>
        </div>
        <div id="map"></div>
        <div id="legend">
            <strong>Legend</strong><br>
            🚌 Bus &nbsp; 🚋 Tram &nbsp; 🚆 Train<br>
            <span style="color:#e63946;">●</span> Alerted (running late)<br>
            <span style="color:#2a6ebb;">●</span> On schedule
        </div>
        <script>
            const map = L.map('map').setView([60.1699, 24.9384], 12);
            L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png').addTo(map);
            let markers = [];

            function makeIcon(mode, alerted) {
                const symbols = { bus: '🚌', tram: '🚋', train: '🚆' };
                const symbol = symbols[mode] || '🚏';
                const bgColor = alerted ? '#e63946' : '#2a6ebb';
                return L.divIcon({
                    html: `<div style="background:${bgColor}; border-radius:50%; width:26px; height:26px; display:flex; align-items:center; justify-content:center; font-size:14px; box-shadow:0 0 3px rgba(0,0,0,0.4);">${symbol}</div>`,
                    className: '',
                    iconSize: [26, 26],
                    iconAnchor: [13, 13]
                });
            }

            async function refresh() {
                const [vehiclesRes, alertsRes] = await Promise.all([fetch('/vehicles'), fetch('/alerts')]);
                const vehicles = await vehiclesRes.json();
                const alerts = await alertsRes.json();
                const alertedRoutes = new Set(alerts.map(a => a.route));

                markers.forEach(m => map.removeLayer(m));
                markers = [];
                vehicles.forEach(v => {
                    const alerted = alertedRoutes.has(v.route);
                    const marker = L.marker([v.lat, v.long], { icon: makeIcon(v.transport_mode, alerted) })
                        .bindPopup(`Route ${v.route} (${v.transport_mode})<br>Delay: ${v.dl}s` +
                            (alerted ? '<br><strong style="color:#e63946">⚠ Running significantly behind schedule</strong>' : ''));
                    marker.addTo(map);
                    markers.push(marker);
                });
            }

            refresh();
            setInterval(refresh, 15000);
        </script>
    </body>
    </html>
    """
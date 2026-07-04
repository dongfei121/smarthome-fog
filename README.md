# SmartHome-Fog

Smart-home IoT platform: sensor layer → fog node → AWS serverless backend.
(H9FECC Fog & Edge Computing CA project)

## Layout

```
config.yaml            all settings (frequencies, batching, dispatcher mode)
sensors/simulator.py   5 sensor types × 3 rooms, MQTT publisher
fog/fog_node.py        filter → anomaly → aggregate → batch → dispatch
fog/dispatcher.py      local / AWS IoT Core dispatchers + SQLite offline buffer
```

## Run locally (week 1)

```bash
# 1. broker
sudo apt-get install -y mosquitto && sudo systemctl start mosquitto

# 2. deps
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt

# 3. two terminals
python fog/fog_node.py
python sensors/simulator.py --anomaly-rate 0.02
```

Simulate a backend outage (store-and-forward demo):
```bash
touch fog/OUTAGE     # dispatch fails, batches buffered in SQLite
rm fog/OUTAGE        # buffered batches replayed in order
```

Change frequency without editing code:
```bash
SHF_BROKER_HOST=localhost SHF_ANOMALY_RATE=0.05 python sensors/simulator.py
```

## AWS mode (week 2+)

Set `fog.dispatcher: aws` in config.yaml, fill `aws:` section with your
IoT Core endpoint and certs from the AWS console.

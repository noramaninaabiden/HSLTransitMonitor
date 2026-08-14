import json
import paho.mqtt.client as mqtt
from kafka import KafkaProducer

KAFKA_TOPIC = "hsl-vehicle-positions"
HSL_TOPIC_FILTER = "/hfp/v2/journey/ongoing/vp/+/+/+/+/+/+/+/+/0/#"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

message_count = 0

def on_connect(client, userdata, flags, reason_code, properties):
    print(f"Connected to HSL MQTT broker: {reason_code}")
    client.subscribe(HSL_TOPIC_FILTER)
    print(f"Subscribed to: {HSL_TOPIC_FILTER}")

def on_message(client, userdata, msg):
    global message_count
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        vp = payload.get("VP")
        if vp is None:
            return
        vp["transport_mode"] = msg.topic.split("/")[6]

        producer.send(KAFKA_TOPIC, value=vp)

        message_count += 1
        print(f"[{message_count}] route={vp.get('route')} "
              f"mode={vp['transport_mode']} "
              f"speed={vp.get('spd')} m/s "
              f"delay={vp.get('dl')}s "
              f"pos=({vp.get('lat')}, {vp.get('long')})")

    except Exception as e:
        print(f"Skipped a message: {e}")

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.on_message = on_message
client.connect("mqtt.hsl.fi", 1883, keepalive=60)
client.loop_forever()
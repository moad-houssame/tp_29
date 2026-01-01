import urllib.request
import urllib.parse
import json
import time
import base64
import sys

# Configuration
HOST = "localhost"
PORT = 15672
USER = "guest"
PASSWORD = "guest"
BASE_URL = f"http://{HOST}:{PORT}/api"

def get_auth_header():
    auth_str = f"{USER}:{PASSWORD}"
    b64_auth = base64.b64encode(auth_str.encode()).decode()
    return {"Authorization": f"Basic {b64_auth}", "Content-Type": "application/json"}

def wait_for_rabbitmq():
    print("Waiting for RabbitMQ to be ready...")
    url = f"{BASE_URL}/overview"
    while True:
        try:
            req = urllib.request.Request(url, headers=get_auth_header())
            with urllib.request.urlopen(req) as response:
                if response.status == 200:
                    print("RabbitMQ is ready!")
                    return
        except Exception:
            time.sleep(2)
            print(".", end="", flush=True)

def create_exchange(name, type="direct", durable=True):
    print(f"Creating Exchange: {name}")
    url = f"{BASE_URL}/exchanges/%2f/{name}"
    data = {
        "type": type,
        "durable": durable,
        "auto_delete": False,
        "internal": False,
        "arguments": {}
    }
    
    req = urllib.request.Request(url, data=json.dumps(data).encode(), headers=get_auth_header(), method="PUT")
    try:
        with urllib.request.urlopen(req) as response:
            print(f"Exchange {name} created: {response.status}")
    except urllib.error.HTTPError as e:
         print(f"Error creating exchange: {e}")

def create_queue(name, durable=True):
    print(f"Creating Queue: {name}")
    url = f"{BASE_URL}/queues/%2f/{name}"
    data = {
        "durable": durable,
        "auto_delete": False,
        "arguments": {}
    }
    req = urllib.request.Request(url, data=json.dumps(data).encode(), headers=get_auth_header(), method="PUT")
    try:
        with urllib.request.urlopen(req) as response:
             print(f"Queue {name} created: {response.status}")
    except urllib.error.HTTPError as e:
         print(f"Error creating queue: {e}")

def bind_exchange_queue(exchange, queue, routing_key=""):
    print(f"Binding Exchange {exchange} to Queue {queue}")
    url = f"{BASE_URL}/bindings/%2f/e/{exchange}/q/{queue}"
    data = {"routing_key": routing_key}
    req = urllib.request.Request(url, data=json.dumps(data).encode(), headers=get_auth_header(), method="POST")
    try:
        with urllib.request.urlopen(req) as response:
             print(f"Binding created: {response.status}")
    except urllib.error.HTTPError as e:
         print(f"Error binding: {e}")

def publish_message(exchange, routing_key, payload):
    print(f"Publishing message to {exchange}")
    url = f"{BASE_URL}/exchanges/%2f/{exchange}/publish"
    data = {
        "properties": {},
        "routing_key": routing_key,
        "payload": payload,
        "payload_encoding": "string"
    }
    req = urllib.request.Request(url, data=json.dumps(data).encode(), headers=get_auth_header(), method="POST")
    try:
        with urllib.request.urlopen(req) as response:
             if response.status == 200:
                 resp_json = json.loads(response.read().decode())
                 if resp_json.get("routed"):
                     print("Message published and routed successfully.")
                 else:
                     print("Message published but NOT routed (check bindings).")
    except urllib.error.HTTPError as e:
         print(f"Error publishing: {e}")

def get_message(queue):
    print(f"Getting message from {queue}")
    url = f"{BASE_URL}/queues/%2f/{queue}/get"
    data = {
        "count": 1,
        "ackmode": "ack_requeue_false", # Consumes message
        "encoding": "auto"
    }
    req = urllib.request.Request(url, data=json.dumps(data).encode(), headers=get_auth_header(), method="POST")
    try:
        with urllib.request.urlopen(req) as response:
             messages = json.loads(response.read().decode())
             if messages:
                 for msg in messages:
                     print(f"Received Message Payload: {msg.get('payload')}")
             else:
                 print("No messages in queue.")
    except urllib.error.HTTPError as e:
         print(f"Error getting message: {e}")

def main():
    wait_for_rabbitmq()
    
    # 2iteExchange
    create_exchange("2iteExchange", type="direct", durable=True)
    
    # 2iteQueue
    create_queue("2iteQueue", durable=True)
    
    # Binding
    bind_exchange_queue("2iteExchange", "2iteQueue", routing_key="")
    
    # Publish
    publish_message("2iteExchange", "", "Hi I'm Oussama from RabbitMQ Script")
    
    # Verify/Get
    time.sleep(1) # wait a bit
    get_message("2iteQueue")

if __name__ == "__main__":
    main()

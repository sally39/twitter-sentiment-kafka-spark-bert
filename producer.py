from dotenv import load_dotenv
load_dotenv()

import os
import time
import json
from kafka import KafkaProducer
import tweepy

# --- Config from environment (.env) ---
BEARER_TOKEN = os.getenv("BEARER_TOKEN")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "twitter-stream")  # match your topic name

if not BEARER_TOKEN:
    raise SystemExit("BEARER_TOKEN is missing. Put it in .env and try again.")

# Simple polling-based producer using Tweepy v2 client (bearer token)
query = "data OR AI OR machinelearning -is:retweet lang:en"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    linger_ms=10
)

client = tweepy.Client(bearer_token=BEARER_TOKEN, wait_on_rate_limit=True)

def fetch_and_send(next_token=None):
    try:
        tweets = client.search_recent_tweets(
            query=query,
            tweet_fields=['created_at','lang'],
            max_results=10,
            next_token=next_token
        )
    except tweepy.Forbidden as e:
        # Common when token/account doesn’t have access
        print("Fetch error: Forbidden (check Twitter API access level).", e)
        return None
    except tweepy.Unauthorized as e:
        print("Fetch error: Unauthorized (check BEARER_TOKEN value).", e)
        return None
    except Exception as e:
        print("Fetch error:", e)
        return None

    if not tweets or not tweets.data:
        return None

    for t in tweets.data:
        payload = {"id": t.id, "text": t.text, "created_at": str(t.created_at)}
        producer.send(KAFKA_TOPIC, payload)
        print("Sent:", payload["id"])

    producer.flush()
    return getattr(tweets.meta, 'next_token', None)

if __name__ == '__main__':
    print("Starting producer (polling). Press Ctrl+C to stop.")
    next_token = None
    try:
        while True:
            next_token = fetch_and_send(next_token)
            time.sleep(5)
    except KeyboardInterrupt:
        print("Producer stopped")


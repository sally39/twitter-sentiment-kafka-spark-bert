# Downloads the Hugging Face model to cache so the streaming job loads faster.
from transformers import pipeline

def download():
    print("Downloading sentiment model (distilbert)...")
    _ = pipeline("sentiment-analysis", model="distilbert-base-uncased-finetuned-sst-2-english")
    print("Model downloaded.")

if __name__ == '__main__':
    download()

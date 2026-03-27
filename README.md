# 🚀 Real-Time Twitter Sentiment Analysis (Kafka + Spark + BERT)

## 📌 Overview
This project demonstrates a **real-time sentiment analysis pipeline** using modern big data and NLP tools.  
It streams tweet data through **Apache Kafka**, processes it using **Apache Spark Structured Streaming**, and classifies sentiment using a **BERT-based model (HuggingFace Transformers)**.

👉 The system runs **fully locally** using Docker and Python, making it ideal for learning and demonstrations.

---

## 🧠 Architecture
![Architecture](assets/architecture.png)

---

## ⚙️ Tech Stack
- **Apache Kafka** – Real-time message streaming  
- **Apache Spark (PySpark)** – Stream processing  
- **HuggingFace Transformers (BERT)** – Sentiment analysis  
- **Docker & Docker Compose** – Containerized Kafka setup  
- **Python (Pandas, JSON)** – Data handling  

---

## ✨ Key Features
- 🔴 Real-time tweet streaming  
- ⚡ Micro-batch processing with Spark  
- 🤖 Transformer-based sentiment classification  
- 🧾 Structured console output  
- 🔐 Secure API key handling using `.env`  

---

## 📸 Demo Output

### 🔹 Spark Streaming Sentiment Output
![Spark Output](assets/spark_output.png)

### 🔹 Kafka Running (Docker)
![Kafka Running](assets/kafka_running.png)

### 🔹 Producer Sending Tweets
![Producer](assets/producer.png)

---

## 🚀 Setup Instructions

### 1. Clone the repository
```bash
git clone https://github.com/YOUR_USERNAME/twitter-sentiment-kafka-spark-bert.git
cd twitter-sentiment-kafka-spark-bert

2. Start Kafka (Docker)
docker-compose up -d

3. Install dependencies
pip install -r requirements.txt

4. Configure environment variables

Create a .env file in the root directory:

TWITTER_API_KEY=your_key
TWITTER_API_SECRET=your_secret
TWITTER_BEARER_TOKEN=your_token
TWITTER_ACCESS_TOKEN=your_access_token
TWITTER_ACCESS_SECRET=your_access_secret

5. Create Kafka topic
python setup_kafka_topic.py

6. Start Producer (Twitter stream)
python producer.py

7. Start Spark Streaming Consumer
python spark_streaming.py

📊 Sample Output

=== Micro-batch 3 ===
 id        text                                   label      score
 101  I love this project!                        POSITIVE   0.99
 102  This is terrible...                         NEGATIVE   0.98


from kafka.admin import KafkaAdminClient, NewTopic
import time

admin = KafkaAdminClient(bootstrap_servers='localhost:9092', client_id='setup')

topic_list = []
topic_list.append(NewTopic(name="tweets", num_partitions=1, replication_factor=1))
try:
    admin.create_topics(new_topics=topic_list, validate_only=False)
    print("Topic 'tweets' created")
except Exception as e:
    print("Topic may already exist or error:", e)
finally:
    admin.close()

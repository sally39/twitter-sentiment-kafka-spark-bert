import streamlit as st
import subprocess
import json
import time

st.title("Live Twitter Sentiment (local demo)")
st.markdown("This demo shows tweets processed locally. Make sure producer and spark_streaming are running.")

st.write("Stream is printed in the Spark console. This is a placeholder Streamlit UI to show how you could extend the dashboard.")
if st.button("Show last few tweets from Kafka (requires kafka-tools)"):
    st.write("Implement UI to read from DB or topic sink for production dashboards.")

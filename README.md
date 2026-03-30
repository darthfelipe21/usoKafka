# Sensor Data Streaming Pipeline
## Overview
This project implements a real-time data streaming pipeline for IoT sensor data. It simulates temperature and humidity readings, streams them through Apache Kafka, stores them in a PostgreSQL database, and visualizes the data using Tableau Desktop. The pipeline demonstrates end-to-end data engineering concepts, including data generation, streaming, storage, and visualization.
Architecture
The pipeline consists of the following components:

### Data Producer: 
A Python script (producer.py) that generates simulated sensor data (temperature and humidity) and sends it to a Kafka topic (sensor_data).
Kafka Cluster: A single-node Kafka cluster with Zookeeper for streaming data.
Data Consumer: A Python script (consumer.py) that consumes messages from the Kafka topic and stores them in a PostgreSQL database.
PostgreSQL Database: Stores sensor data in the sensor_readings table within the sensor_db database.
Tableau Desktop: Visualizes the data with real-time charts, such as a dual-axis line chart showing the sum of humidity and average temperature over time.

### Prerequisites
To run this project, ensure you have the following installed:

**Docker Desktop:** For running Kafka and Zookeeper containers.
**Python 3.8+:** For running the producer and consumer scripts.
**PostgreSQL 13+:** For storing sensor data.
**Tableau Desktop:** For data visualization.
**DBeaver (optional):** For managing the PostgreSQL database.
### Python libraries:
**kafka-python:** For Kafka integration.
**psycopg2-binary:** For PostgreSQL connectivity.
**faker:** For generating simulated data.


## Project Structure

**docker-compose.yml:** Configures Kafka and Zookeeper containers.
**producer.py:** Generates and sends simulated sensor data to Kafka.
**consumer.py:** Consumes Kafka messages and stores them in PostgreSQL.

# 🚗 Real-Time Traffic Sensor Analysis Pipeline

A comprehensive Big Data engineering project that simulates, processes, and analyzes real-time traffic sensor data using **Apache Spark Structured Streaming**, **Kafka**, and **MinIO (S3)**.

## 📌 Overview

This project demonstrates an end-to-end data pipeline ("ETL on Streaming") designed to handle IoT sensor events. The system ingests raw speed and engine data, enriches it with static reference data (car models, colors) stored in a Data Lake, detects driving anomalies in real-time, and performs windowed aggregations for monitoring.

## 🛠 Tech Stack

* **Language:** Python 3.8+
* **Processing Engine:** Apache Spark (PySpark), Structured Streaming
* **Message Broker:** Apache Kafka
* **Storage (Data Lake):** MinIO (S3 Compatible Object Storage)
* **Environment:** Docker & Docker Compose
* **Format:** Parquet & JSON

## 🏗 Architecture & Flow

The pipeline consists of 5 main stages:

1.  **Dimension Setup:** Loading static reference data (Car Models, Colors) into the Data Lake (S3).
2.  **Data Generation:** A Python-based generator simulates 20 vehicles sending telemetry data (Speed, RPM, Gear) to Kafka every second.
3.  **Stream Enrichment:** Spark reads raw events from Kafka, joins them with static data from S3, calculates `expected_gear`, and writes back to a new Kafka topic.
4.  **Anomaly Detection:** Analyzing the enriched stream to flag dangerous driving events (Over-speeding, RPM redlining, Gear mismatch).
5.  **Analytics:** Aggregating alerts in 15-minute tumbling windows to monitor trends (e.g., "How many black cars were speeding?").

---

## 🚀 Project Components

### 1. Data Lake Setup (Batch)
Scripts to initialize the Data Lake with reference data.
* `ex1_models.py`: Ingests car brand/model data to S3 (Parquet).
* `ex2_colors.py`: Ingests color codes to S3 (Parquet).
* `ex3_cars.py`: Generates a fleet of 20 random vehicles with unique IDs.

### 2. The Generator (Source)
* `ex4_generator.py`: Simulates IoT devices.
    * **Topic:** `sensors-sample`
    * **Payload:** `{"event_id": "...", "car_id": 100, "speed": 120, "rpm": 4000, "gear": 5}`

### 3. Stream Processing (ETL)
* `ex5_enrichment.py`:
    * **Input:** `sensors-sample` (Kafka)
    * **Logic:** Joins stream with S3 lookups. Adds `driver_id`, `model_name`, and calculates `expected_gear` logic based on speed.
    * **Output:** `samples-enriched` (Kafka)

### 4. Alert Engine
* `ex6_alerts.py`:
    * **Input:** `samples-enriched`
    * **Logic:** Filters specific conditions:
        * Speed > 120 km/h
        * RPM > 6000
        * Actual Gear != Expected Gear
    * **Output:** `alert-data` (Kafka)

### 5. Real-Time Aggregation
* `ex7_counter.py`:
    * **Input:** `alert-data`
    * **Logic:** 15-minute Window Aggregation.
    * **Metrics:** Max speed, Max RPM, Count of alerts by Car Color.
    * **Output:** Console / Dashboard.

---

## 💻 How to Run

### Prerequisites
* Docker containers running for **Kafka** and **MinIO**.
* Python environment with `pyspark` and `kafka-python`.

### Execution Order
1.  **Initialize Data:** Run EX1, EX2, and EX3 to populate S3.
2.  **Start Generator:** Run `python ex4_generator.py` (Keep running in background).
3.  **Start Processors:** Run the Spark jobs in separate terminals:
    ```bash
    python ex5_enrichment.py
    python ex6_alerts.py
    python ex7_counter.py
    ```

---
*Created by Natan Shete | Data Engineering Portfolio*
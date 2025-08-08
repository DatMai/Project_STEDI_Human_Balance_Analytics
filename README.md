# 🏋️‍♂️ STEDI Human Balance Analytics

## 📌 Introduction
This project focuses on building a **data lakehouse solution** for the STEDI Step Trainer — a device designed to train users in balance exercises while collecting motion sensor data.  
Using **Apache Spark** and **AWS Glue**, we process, curate, and prepare data so that data scientists can train a **machine learning model** to detect steps accurately in real-time.

---

## 📂 Project Description

The **STEDI Step Trainer**:
- Trains users to perform a balance exercise.
- Includes sensors that measure object distance.
- Works alongside a mobile app that:
  - Collects accelerometer data (X, Y, Z axes).
  - Gathers customer details.
  - Communicates with the Step Trainer.

**Business Goal**:  
Use curated motion sensor data to train an ML model for accurate step detection — while respecting privacy by including only the data from customers who have agreed to share their information.

---

## 🛠 Tools & Technologies
- **Apache Spark** – Large-scale data processing.
- **AWS Glue** – ETL pipelines for data extraction and curation.
- **AWS S3** – Data lake storage.
- **AWS Athena** – Query curated datasets.
- **Python** – Data transformation logic.

---

## 📊 Data Sources
- **Step Trainer Sensor Data** – Measures detected object distance.
- **Mobile App Accelerometer Data** – Captures movement in X, Y, Z coordinates.
- **Customer Data** – Includes customer details and consent status.

---

## 🔄 Workflow
1. **Data Extraction**
   - Load raw sensor, accelerometer, and customer data from multiple sources.
2. **Data Filtering**
   - Select only customers who have given consent.
3. **Data Transformation**
   - Standardize formats, clean missing/invalid values.
4. **Data Curation**
   - Create **curated step trainer datasets** ready for ML training.
5. **Data Storage**
   - Store curated datasets in AWS S3 as part of the data lakehouse.
6. **Data Querying**
   - Enable analytics using AWS Athena.

---

## 🎯 Deliverables
- AWS Glue ETL jobs for:
  - Extracting raw data.
  - Cleaning and transforming.
  - Creating curated ML-ready datasets.
- Verified S3 data lakehouse structure.
- SQL queries via Athena to validate results.

---

## ✅ Expected Outcome
- A **scalable** and **privacy-compliant** data lakehouse.
- Curated, machine learning–ready datasets that improve real-time step detection accuracy.
- Reusable ETL workflows for future data ingestion.

---

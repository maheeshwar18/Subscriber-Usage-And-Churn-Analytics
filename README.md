# Subscriber Usage & Churn Analytics

An end-to-end Data Engineering project built using Databricks, PySpark, Delta Lake, Auto Loader, Lakeflow Spark Declarative Pipelines, and Databricks AI/BI Dashboards.

This project implements the Medallion Architecture (Bronze, Silver, and Gold) to transform raw telecom data into clean, validated, and business-ready datasets for subscriber usage, churn, revenue, and customer support analytics.

## Project Overview

Telecommunication companies generate large volumes of data related to subscribers, mobile plans, monthly usage, billing, and customer support activities.

The objective of this project is to develop an end-to-end data engineering pipeline that ingests, cleans, validates, transforms, and analyzes telecom data to identify subscriber churn patterns, understand usage behavior, evaluate revenue performance, and generate meaningful business insights.

## Source Datasets

The project uses four CSV datasets:

- plans.csv
- subscribers.csv
- usage.csv
- tickets.csv

## Technologies Used

| Technology | Purpose |
|---|---|
| Databricks | Data engineering and analytics platform |
| PySpark | Data processing and transformations |
| Python | Pipeline development |
| Delta Lake | Reliable data storage |
| Auto Loader | Incremental file ingestion |
| Lakeflow Spark Declarative Pipelines | Data pipeline development |
| Databricks AI/BI Dashboards | Data visualization and reporting |

## Project Architecture

The project follows the Medallion Architecture, dividing the data processing workflow into three layers.

### 1. Bronze Layer – Raw Data Ingestion

The Bronze layer ingests raw telecom CSV files using Databricks Auto Loader.

**Key Operations:**

- Ingest raw CSV datasets.
- Preserve source values as strings.
- Add ingestion timestamps.
- Capture source file names.
- Store ingested data as Delta streaming tables.

**Bronze Tables:**

- bronze_plans
- bronze_subscribers
- bronze_usage
- bronze_tickets

### 2. Silver Layer – Data Cleaning and Validation

The Silver layer processes raw data and prepares it for reliable analytics.

**Key Operations:**

- Remove unnecessary spaces.
- Standardize text fields.
- Convert columns into appropriate data types.
- Validate required fields and business rules.
- Identify duplicate business keys.
- Separate valid and rejected records.
- Capture validation reasons for rejected records.
- Validate dates, subscriber statuses, usage values, and ticket information.

**Silver Tables:**

| Dataset | Validated Table | Clean Table | Rejected Table |
|---|---|---|---|
| Plans | silver_plans_validated | silver_plans | silver_plans_rejected |
| Subscribers | silver_subscribers_validated | silver_subscribers | silver_subscribers_rejected |
| Usage | silver_usage_validated | silver_usage | silver_usage_rejected |
| Tickets | silver_tickets_validated | silver_tickets | silver_tickets_rejected |

### 3. Gold Layer – Business Analytics

The Gold layer contains aggregated and business-ready datasets created from validated Silver data.

**Gold Tables:**

| Gold Table | Purpose |
|---|---|
| gold_churn_summary | Subscriber churn analysis by region and plan |
| gold_usage_summary | Monthly usage and revenue analysis |
| gold_ticket_summary | Customer support and ticket performance analysis |
| gold_churn_drivers | Analysis of factors associated with subscriber churn |

These tables serve as the foundation for the telecom analytics dashboard.

## Pipeline Implementation

The project uses Lakeflow Spark Declarative Pipelines (SDP) to define and execute the Bronze, Silver, and Gold layers.

**Pipeline Configuration:**

- Target Catalog: telecom
- Target Schema: default
- Architecture: Medallion Architecture
- Processing Framework: PySpark
- Pipeline Layers: Bronze, Silver, Gold

**Pipeline Source Files:**

- bronze.py
- silver.py
- gold.py

### Pipeline Screenshot

**Telecom Pipeline**

![Telecom Pipeline](Screenshots/Telecome_Pipeline.png)

## Dashboard – Subscriber Usage and Churn Analytics

An interactive Databricks AI/BI Dashboard was developed using the Gold-layer tables.

The dashboard consists of three analytical pages.

### Page 1: Churn Overview

**Key Performance Indicators:**

- Total Subscribers
- Churned Subscribers
- Churn Rate %
- Active Subscribers

**Visualizations:**

- Churn rate by region
- Churn rate by plan
- Churn reasons distribution
- Subscribers by plan type

**Churn Overview**

![Churn Overview](Screenshots/Churn_Overview.jpg)

### Page 2: Usage and Revenue

**Key Performance Indicators:**

- Total Subscriber-Months
- Average Revenue Per User (ARPU)
- Total Data Usage
- Total Dropped Calls

**Visualizations:**

- Monthly revenue trend
- Data usage per subscriber by plan type
- Dropped calls per subscriber by region
- ARPU by region

**Usage and Revenue**

![Usage and Revenue](Screenshots/Usage_And_Revenue.jpg)

### Page 3: Support and Churn Drivers

**Key Performance Indicators:**

- Total Support Tickets
- Average Resolution Hours
- Escalated Tickets
- Churn Rate of Subscribers with 3 or More Tickets

**Visualizations:**

- Tickets by category
- Average resolution hours by region
- Churn rate by ticket band
- Churn rate by network band

**Support and Churn Drivers**

![Support and Churn Drivers](Screenshots/Support_And_Churn_Drivers.jpg)

## Data Validation and Reconciliation

The Silver layer separates valid and rejected records based on defined validation rules.

**Silver Layer Results:**

| Dataset | Bronze Records | Valid Records | Rejected Records |
|---|---:|---:|---:|
| Plans | 8 | 5 | 3 |
| Subscribers | 910 | 857 | 53 |
| Usage | 4,787 | 4,693 | 94 |
| Tickets | 1,293 | 1,239 | 54 |

**Reconciliation Rule:**

Bronze Records = Valid Records + Rejected Records

## Business Questions Addressed

This project helps answer important telecom business questions:

- How many subscribers are active and how many have churned?
- What is the overall subscriber churn rate?
- Which regions experience the highest churn?
- Which mobile plans have the highest churn rate?
- What are the major recorded reasons for subscriber churn?
- How does monthly data usage vary across plan types?
- Which regions experience the highest number of dropped calls?
- What is the average revenue per subscriber?
- How much revenue is generated by prepaid and postpaid subscribers?
- How many customer support tickets are raised?
- Which ticket categories occur most frequently?
- How long does it take to resolve customer support tickets?
- Do subscribers with more support tickets have higher churn rates?
- Is poor network quality associated with higher subscriber churn?
- How many records were rejected during data validation?
- Do Bronze, Silver, and Gold records reconcile correctly?

## GitHub Repository Structure

```text
Subscriber-Usage-And-Churn-Analytics/
│
├── README.md
│
├── Bronze/
│   └── bronze.py
│
├── Silver/
│   └── silver.py
│
├── Gold/
│   └── gold.py
│
└── Screenshots/
    ├── Churn_Overview.jpg
    ├── Support_And_Churn_Drivers.jpg
    ├── Telecome_Pipeline.png
    └── Usage_And_Revenue.jpg
```

## Key Learnings

Through this project, I gained practical experience in:

- Implementing Medallion Architecture.
- Ingesting CSV files using Databricks Auto Loader.
- Building data pipelines using PySpark.
- Cleaning and validating telecom datasets.
- Implementing business validation rules.
- Handling duplicate and rejected records.
- Working with Delta Lake tables.
- Developing Lakeflow Spark Declarative Pipelines.
- Creating Gold-layer analytical datasets.
- Analyzing subscriber churn and usage patterns.
- Building interactive Databricks AI/BI Dashboards.
- Transforming raw data into business-ready insights.

## Project Information

**Project:** Subscriber Usage & Churn Analytics

**Focus Areas:** Data Engineering | PySpark | Databricks | Medallion Architecture | Telecom Analytics | Data Quality | Business Intelligence

## Connect With Me

**LinkedIn:** [Maheeshwar Ravula](https://www.linkedin.com/in/maheeshwar-ravula/)

**GitHub:** [maheeshwar18](https://github.com/maheeshwar18)

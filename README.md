# Weather Station Comparison System on AWS

## Overview

This project implements a cloud-based Big Data pipeline for collecting, processing, and comparing weather observations from multiple measurement stations. The system is built entirely on Amazon Web Services (AWS) and demonstrates a complete data engineering workflow consisting of data acquisition, buffering, storage, distributed processing, and visualization.

Weather data are retrieved from a REST API, streamed through Amazon Kinesis, stored in Amazon S3, processed using Apache Spark on Amazon EMR, and finally visualized in Amazon SageMaker.

---

# Before run

Before running any code fill required variables at the top of these files:
- api_collector.ipynb - BASE_URL, TOKEN, BUCKET, STREAM NAME
- visualisation.ipynb - bucket
- anomaly_frequency.py - BUCKET
- comfort_index.py - BUCKET
- station_comparison.py - BUCKET

---

# Project Objectives

The objective of the project is to compare weather conditions measured at multiple stations and identify possible microclimate differences.

The implemented analysis includes:

* Average temperature
* Average humidity
* Average atmospheric pressure
* Average wind speed
* Total rainfall
* Comfort index
* Weather anomaly frequency

---

# System Architecture

<p align="center">
<img src="images/architecture.png" width="900">
</p>

The application follows a five-layer architecture:

| Layer            | AWS Service          | Description                                      |
| ---------------- | -------------------- | ------------------------------------------------ |
| Data Acquisition | SageMaker            | Downloads weather measurements from the REST API |
| Buffering        | Amazon Kinesis       | Streams incoming measurements                    |
| Distribution     | Amazon S3            | Stores raw and processed datasets                |
| Calculation      | Amazon EMR + PySpark | Performs distributed analytics                   |
| Presentation     | SageMaker            | Creates comparative charts and summary tables    |

---

# Repository Structure

```text
Weather-Comparison-AWS/

│
├── README.md
│
├── notebooks/
│   ├── api_collector.ipynb
│   └── visualization.ipynb
│
├── scripts/
│   ├── station_comparison.py
│   ├── comfort_index.py
│   └── anomaly_frequency.py
│
├── images/
│   ├── architecture.png
│   ├── summary_table.png
│   ├── temperature_comparison.png
│   ├── humidity_comparison.png
│   ├── pressure_comparison.png
│   ├── rainfall_comparison.png
│   ├── wind_speed_comparison.png
│   ├── comfort_index_comparison.png
│   └── anomaly_frequency_comparison.png
│
├── results/
|   └── summary_table.csv
```

---

# Processing Workflow

```text
Weather REST API
        │
        ▼
api_collector.ipynb
        │
        ├────────► Amazon Kinesis
        │
        ▼
Amazon S3 (Raw Data)
        │
        ▼
Amazon EMR
(PySpark Jobs)
        │
        ├── station_comparison.py
        ├── comfort_index.py
        └── anomaly_frequency.py
        │
        ▼
Amazon S3 (Processed Data)
        │
        ▼
visualization.ipynb
        │
        ▼
Comparative Charts & Analysis
```

---

# Project Components

## Data Acquisition Layer

The acquisition layer is implemented as a SageMaker notebook (`api_collector.ipynb`).

Its responsibilities include:

* connecting to the provided REST API,
* retrieving historical weather observations,
* downloading measurements from all available weather stations,
* storing raw data in Amazon S3,
* streaming every measurement into Amazon Kinesis.

The retrieved weather measurements contain:

* timestamp
* station identifier
* temperature
* humidity
* pressure
* wind speed
* wind direction
* rainfall
* cloud cover

---

## Buffering Layer

Amazon Kinesis Data Streams acts as the buffering layer between the acquisition and processing components.

Its role is to:

* receive incoming weather measurements,
* temporarily buffer the stream,
* decouple producers from consumers,
* enable future real-time processing.

---

## Distribution Layer

Amazon S3 serves as the project's data lake.

The bucket stores both raw and processed datasets.

Raw data are organized by station:

```text
raw/

station=GDN_01/
station=GDN_02/
station=GDY_01/
station=SOP_01/
```

Processed results are stored separately for each analytical metric.

---

## Calculation Layer

Distributed data processing is performed on an Amazon EMR cluster using Apache Spark and PySpark.

Three Spark applications were implemented.

### station_comparison.py

Calculates:

* average temperature
* average humidity
* average pressure
* average wind speed
* total rainfall

---

### comfort_index.py

Calculates a weather comfort index based on average temperature and humidity.

The implemented formula favors conditions close to:

* 22°C
* 50% relative humidity

Higher values correspond to more comfortable environmental conditions.

---

### anomaly_frequency.py

Detects unusual weather observations using the statistical criterion:

**mean ± 2 × standard deviation**

Anomalies are detected for:

* temperature
* pressure
* rainfall

The total number of anomalies is calculated separately for each station.

---

## Presentation Layer

The visualization notebook (`visualization.ipynb`) automatically loads the newest processed datasets from Amazon S3.

It generates:

* comparison charts,
* summary tables,
* graphical analysis of weather differences between stations.

---

# Results

## Summary Table

<p align="center">
<img src="images/summary_table.png" width="900">
</p>

The table summarizes all calculated weather metrics for every station and serves as the basis for the comparative analysis.

---

## Average Temperature

<p align="center">
<img src="images/temperature_comparison.png" width="700">
</p>

The average temperature comparison indicates small thermal differences between stations, suggesting the influence of local environmental conditions.

---

## Average Humidity

<p align="center">
<img src="images/humidity_comparison.png" width="700">
</p>

Humidity values remain relatively consistent while still revealing local atmospheric variations.

---

## Average Atmospheric Pressure

<p align="center">
<img src="images/pressure_comparison.png" width="700">
</p>

Atmospheric pressure varies only slightly between locations, which is expected for stations within the same geographical region.

---

## Total Rainfall

<p align="center">
<img src="images/rainfall_comparison.png" width="700">
</p>

Rainfall totals differ among stations, illustrating localized precipitation patterns and weather variability.

---

## Average Wind Speed

<p align="center">
<img src="images/wind_speed_comparison.png" width="700">
</p>

Wind speed comparison reveals differences that may be associated with terrain and proximity to the Baltic Sea.

---

## Comfort Index

<p align="center">
<img src="images/comfort_index_comparison.png" width="700">
</p>

The comfort index combines average temperature and humidity into a single metric describing overall weather comfort.

Stations with higher values provide environmental conditions closer to the assumed optimal values.

---

## Weather Anomaly Frequency

<p align="center">
<img src="images/anomaly_frequency_comparison.png" width="700">
</p>

Anomalies were detected using a statistical threshold of two standard deviations from the mean.

Stations exhibiting more anomalies indicate greater variability in local weather conditions.

---

# Technologies

* Python
* Apache Spark (PySpark)
* Amazon EMR
* Amazon SageMaker
* Amazon S3
* Amazon Kinesis Data Streams
* REST API
* Pandas
* Matplotlib
* Boto3

---

# Conclusion

The project demonstrates a complete cloud-native weather analytics pipeline implemented using AWS services.

By integrating an external REST API with Amazon Kinesis, Amazon S3, Amazon EMR, and Amazon SageMaker, the application provides a scalable and modular solution for collecting, processing, and visualizing weather data.

The layered architecture separates data acquisition, buffering, storage, distributed computation, and presentation, making the system easy to maintain and extend.

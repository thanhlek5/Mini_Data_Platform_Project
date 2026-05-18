# Mini_Data_Platform_Project
dự án end to end xây dựng mini data platform

# 1. Ý tưởng chính

**Yêu cầu từ JD**: 
* Bachelor's degree
* 3+ years' experience of building ETL/ELT pipelines
- Proven competency in solution design, development, implementation, reporting and analysis
- Proficiency in Apache-Spark, Python and SQL languages
- Proficiency in working with Text, Delta, Parquet, JSON, CSV, and XML data formats.
- Working knowledge of Spark structured streaming
- AWS infrastructure experience, specifically working with S3
- Solid understanding of git-based version control, DevOps, and CI/CD. Experience of working on Atlassian stack a plus
- Knowledge of common web API frameworks and web services
- Strong teamwork, relationship, and client management skills, and the ability to influence peers and senior management to accomplish team goals
- Willingness to embrace modern technology, best practice, and ways of work

**ý tưởng của dự án là:** 

Xây một pipeline Data Engineering mô phỏng mô trường thật: lấy dữ liệu từ nhiều nguồn, đưa vào data lake, xử lý bằng spark, pyspark/SQL qua các lớp Bronze, Silver, Gold, kiểm tra chất lượng dữ liệu, rồi tạo bảng dashboard phục vụ phân tích vận hành.  

**Flow chính của dự án**

```
Raw Data Sources
    ↓
Bronze Layer
    ↓
Silver Layer
    ↓
Gold Layer
    ↓
Dashboard / Analytics / Monitoring
```

# 2. Về dữ liệu

Vì yêu cầu từ JD là cần phải đa dạng format, nhưng dữ liệu từ chính phủ là banquet và csv format nên ta sẽ cần phải làm đa dạng nó lên. 

**Dữ liệu chính** 

Ta sẽ lấy dữ liệu của yellow, green taxi trong 3 tháng đầu của năm 2026.
```
NYC Taxi Trip Data
Format: Parquet
Volume: 1-3 tháng lúc đầu
```

**Dữ liệu phụ**

để có thể làm đã dạng đầu vào dữ liệu ta cần thêm các dữ liệu khác: 
```
taxi_zone_lookup.csv          # CSV
weather_data.json             # JSON từ API hoặc file lưu lại
driver_profiles.csv           # CSV giả lập
partner_rate_card.xml         # XML giả lập
app_logs.txt                  # TXT giả lập
```

**Mock API**

Ngoài ra để làm đa dạng thêm ta có thể cân nhắc việc mock api . Ta có thể dùng FastAPI để thực hiện điều đó. 

# 3. technical 

VÌ đây là dự án xây dựng mini data platform. Nên cần sẽ có những technical sau: 

### Data srouce 

Dự án sẽ ingest nhiều loại dữ liệu để bám sát Yêu cầu: 
```
1. NYC Taxi Trips
   - Format: Parquet
   - Vai trò: dữ liệu chuyến đi chính

2. Taxi Zone Lookup
   - Format: CSV
   - Vai trò: mapping LocationID sang khu vực

3. Weather Data
   - Format: JSON/API
   - Vai trò: enrich dữ liệu chuyến đi theo thời tiết

4. Driver Profiles
   - Format: CSV giả lập
   - Vai trò: thông tin tài xế, dùng cho driver analytics

5. Partner Rate Card
   - Format: XML giả lập
   - Vai trò: quy tắc phụ phí / fare validation

6. Application Logs
   - Format: TXT giả lập
   - Vai trò: monitoring pipeline

1. Streaming Trip Events (Nếu dư thời gian)
   - Format: JSON stream
   - Vai trò: mô phỏng realtime events
```

Các format Lá cover được: 
```
Parquet, CSV, JSON, XML, TXT, Delta
```


### Store Layer

**local:**
```
data/
├── raw/
├── bronze/
├── silver/
├── gold/
└── checkpoints/
```

Dùng: 
```
Local filesystem + Delta Lake
```

**cloud:**

ta sẽ lưu trữ trên Cloud cụ thể là dùng R2 của cloudflare. Bạn có thể dùng S3/ databrick của AWS nhưng để tiết kiểm thì Lá sẽ dùng R2.

```
r2://nyc-taxi-lakehouse/
├── raw/
├── bronze/
├── silver/
├── gold/
└── checkpoints/
```

Vì đây là dự án cho portfolio intern thì Lá có thể chọn việc lưu ở local nhưng R2 của cloudflare khá rẻ và còn có gói ưu đãi cho sinh viên nêu chọn R2 là hợp lý. Nếu bạn có dư dã tiền thì có thể cân nhắc S3 của AWS. 

### LakeHouse Architeture

Dự án này sẽ chia làm 3 tầng layer chính: 

**Bronze layer**

Đây là tầng dữ liệu thô 

Nhiệm vụ là: 
```
- Đọc dữ liệu từ raw source
- Giữ gần nguyên bản
- Thêm metadata
- Lưu thành Delta table
```

Metadata thêm vào: 
```
ingestion_time
source_file
pipeline_run_id
batch_id
```

**Silver layer**

Tầng dữ liệu đã làm sạch

Nhiệm vụ: 
```
- Rename columns
- Cast data type
- Parse timestamp
- Remove duplicates
- Handle nulls
- Validate business rules
- Join với lookup/weather/driver
```
**Gold layer**

Tầng phân tích và làm dashboard

Nhiệm vụ: 
```
- Aggregate
- Build business metrics
- Build monitoring metrics
- Build data quality summary
```


# 4 Stacks trong dự án 

## Core Data engineer stacks  and file format

Đây là những Stacks chính của project.

| stack            | Dùng                                                  |
| ---------------- | ----------------------------------------------------- |
| Python           | Viết pipeline, srcipt tải data, generate data giả lập |
| Pyspark          | Xử lý dữ liệu lớn, Bronze -> Silver -> Gold           |
| Spark SQL        | Truy vấn dữ liệu                                      |
| Delta Lake       | Lưu dữ liệu dạng lake house                           |
| parquet          | kiểu dữ liệu chính cho data                           |
| xml,csv,json,txt | kiểu dữ liệu đầu vào                                  |

## Storage Stack

| Stack                     | Vai trò                                   |
| ------------------------- | ----------------------------------------- |
| **AWS S3**                | Object storage đúng theo JD               |
| **Cloudflare R2 / MinIO** | Phương án tiết kiệm thay S3 khi làm local |
| local system              | lưu trên máy                              |

Trong dự án này sẽ ưu tiên dùng R2.

## Compute / Platform Stack

| Stack                            | Vai trò                                  |
| -------------------------------- | ---------------------------------------- |
| **Local PySpark**                | Chạy pipeline trên máy cá nhân           |
| **Databricks Community / Trial** | Chạy notebook/job kiểu gần production    |
| **Databricks Jobs**              | Orchestrate pipeline nếu dùng Databricks |
| **Databricks SQL Dashboard**     | Làm dashboard nếu dùng Databricks        |
## API/ Data ingestion stack


| stack          | vai trò                                       |     |
| -------------- | --------------------------------------------- | --- |
| Request        | Gọi open-meteo weather API                    |     |
| Open-meteo API | Lấy weather data dạng json                    |     |
| Fast API       | Tạo Mock API  chi trip event hoặc driver data |     |
| Faker          | Generate driver profile, logs, fake event     |     |
Nguồn API: 
```
NYC Taxi Data       → Parquet
Open-Meteo API      → JSON
Taxi Zone Lookup    → CSV
Driver Profiles     → CSV giả lập
Rate Card           → XML giả lập
App Logs            → TXT giả lập
Streaming Events    → JSON giả lập
```
## Streaming stack 

| Stack                          | Vai trò                                     |
| ------------------------------ | ------------------------------------------- |
| **Spark Structured Streaming** | Xử lý JSON events realtime giả lập          |
| **File-based streaming**       | Generator ghi JSON file liên tục vào folder |
| **Checkpointing**              | Đảm bảo stream tiếp tục từ vị trí cũ        |
| **Kafka / Redpanda**           | Optional, không bắt buộc                    |
```
Spark Structured Streaming + JSON file stream + checkpoint

```
khi nào hoàn thành thì có thể suy nghĩ đến việc dùng kafka.

## Data quallity stack 

|Stack|Vai trò|
|---|---|
|**PySpark custom checks**|Viết rule kiểm tra chất lượng dữ liệu|
|**Delta table dq_check_results**|Lưu kết quả check|
|**Spark SQL**|Tổng hợp data quality score|

## Monitoring Stack 

|Stack|Vai trò|
|---|---|
|**Custom pipeline logger**|Ghi trạng thái pipeline|
|**Delta table pipeline_run_logs**|Lưu log chạy pipeline|
|**Spark SQL**|Tạo bảng monitoring|
|**Dashboard**|Hiển thị pipeline health|
Monitoriing sẽ track: 
```
run_id
pipeline_name
status
rows_read
rows_written
duration_seconds
error_message
latest_ingestion_time
```
Bảng chính: 
```
pipeline_run_logs
gold_pipeline_monitoring
```

## Dashboard anhd BI stack

|Stack|Khi nào dùng|
|---|---|
|**Streamlit**|Dễ làm, dễ demo local|
|**Databricks SQL Dashboard**|Nếu dùng Databricks|
|**Power BI**|Nếu muốn show BI dashboard đẹp|
|**Plotly**|Vẽ chart trong Streamlit|
ở đây sẽ dùng Streamlit là chính vì chỉ cần làm dashboard đơn giãn.

Dashboard có 2 phần: 

```
Business Dashboard:
- Daily revenue
- Top pickup zones
- Hourly demand
- Weather impact

Data Platform Dashboard:
- Data quality score
- Failed checks
- Rows processed
- Pipeline status
```
## Testing Stack 

| Stack            | Vai trò                            |
| ---------------- | ---------------------------------- |
| **pytest**       | Unit test Python/PySpark functions |
| **pytest-spark** | Optional, hỗ trợ test Spark        |
| **ruff**         | Lint code Python                   |
| **mypy**         | Optional, type checking            |
```
test_clean_trips.py
test_data_quality.py
test_paths.py
test_gold_tables.py
```

## Deploy stack 


| Stack      | Vai trò                                                               |
| ---------- | --------------------------------------------------------------------- |
| **Render** | Deploy Streamlit dashboard vì hỗ trợ Python web service chạy liên tục |
| **Vercel** | Optional, dùng cho landing page/frontend nếu cần                      |

Với dự án này dùng Render là lựa chọn thông minh hơn vì streamlit cần 1 server python chạy liên tục nhưng vercel mạnh cho frontend/serverless nhưng nhực điểm là serverless function có giới hạn thời gian chạy nên không phù hợp để host streamlit lên. Thế nên mới có lựa chọn thay thế đó là Render. Vì Render hỗ trợ web services cho Python app có workflow deploy từ github. 

# cấu trúc thư mục 

```
Gotymex_prj/
│
├── README.md
├── requirements.txt
├── .gitignore
├── .env.example
├── agents.md
├── skills.md
│
├── configs/
│   ├── local.yaml
│   ├── r2.yaml
│   └── databricks.yaml
│
├── data/
│   ├── raw/
│   │   ├── taxi_trips/
│   │   ├── taxi_zones/
│   │   ├── weather/
│   │   ├── drivers/
│   │   ├── rate_card/
│   │   ├── app_logs/
│   │   ├── api/
│   │   └── streaming_events/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── checkpoints/
│
├── src/
│   ├── common/
│   ├── ingestion/
│   ├── transformation/
│   ├── gold/
│   ├── quality/
│   ├── monitoring/
│   ├── streaming/
│   └── storage/
│
├── jobs/
│   ├── 01_ingest_bronze.py
│   ├── 02_transform_silver.py
│   ├── 03_build_gold.py
│   ├── 04_run_data_quality.py
│   ├── 05_build_monitoring.py
│   ├── 06_upload_gold_to_r2.py
│   └── 07_run_streaming.py
│
├── scripts/
│   ├── download_taxi_data.py
│   ├── fetch_weather_data.py
│   ├── fetch_mock_api_data.py
│   │
│   └── data_generation/
│       ├── generate_driver_profiles.py
│       ├── generate_rate_card_xml.py
│       ├── generate_app_logs.py
│       ├── generate_streaming_events.py
│       └── generate_all_fake_data.py
│
├── mock_api/
│   ├── main.py
│   ├── routers/
│   │   ├── health.py
│   │   ├── drivers.py
│   │   └── trip_events.py
│   ├── services/
│   │   ├── driver_service.py
│   │   └── event_service.py
│   └── schemas/
│       ├── driver.py
│       └── trip_event.py
│
├── app/
│   ├── dashboard.py
│   ├── pages/
│   │   ├── 1_business_dashboard.py
│   │   └── 2_data_platform_dashboard.py
│   └── utils/
│       ├── load_data.py
│       └── charts.py
│
├── tests/
├── docs/
├── notebooks/
├── deployment/
└── .github/
```

# Environment


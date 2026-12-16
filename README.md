# Python API to MySQL ETL Pipeline

## Project Overview

This project implements an end-to-end ETL (Extract, Transform, Load) pipeline using Python. It extracts employee data from the RandomUser API, transforms and cleans the JSON responses using Pandas, and loads the processed records into a MySQL database.

The pipeline is designed to handle API failures, prevent duplicate records, maintain execution logs, and resume processing from the last successfully loaded page using a checkpoint mechanism.

The project demonstrates practical Data Engineering concepts involved in building a reliable API-based data ingestion pipeline.

## Project Objectives

- Extract 10,000 employee records from an external REST API.
- Handle nested JSON responses and extract relevant employee attributes.
- Transform raw API data into structured records.
- Perform data cleaning and duplicate removal using Pandas.
- Load processed records into MySQL.
- Implement logging for monitoring pipeline execution.
- Handle temporary API failures using retry mechanisms.
- Implement checkpoint-based recovery to resume failed pipeline executions.
- Use MySQL transactions to maintain consistency between employee data and checkpoint updates.

## ETL Architecture

```text
             RandomUser API
                    |
                    |
                 EXTRACT
                    |
          Fetch paginated JSON data
                    |
                    v
                TRANSFORM
                    |
       Extract required JSON attributes
                    |
                    v
              PANDAS DATAFRAME
                    |
                    |
                  CLEAN
                    |
       Remove duplicates and invalid IDs
                    |
                    v
                  LOAD
                    |
          Insert / Update records
                    |
                    v
              MySQL Database
                    |
          +---------+---------+
          |                   |
          v                   v
      Employees          ETL Checkpoint
        Table                Table
```

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Main programming language |
| Requests | REST API integration |
| Pandas | Data transformation and cleaning |
| PyMySQL | Python-MySQL connectivity |
| MySQL | Relational database |
| Logging | Pipeline monitoring and error tracking |
| Python-dotenv | Environment variable management |
| Git & GitHub | Version control and project hosting |

## Data Source

**API:** https://randomuser.me/api/

The RandomUser API provides randomly generated user information in JSON format.

The pipeline retrieves employee-like records using API pagination and a fixed seed.

### API Configuration

- Target records: 10,000
- Records per page: 1,000
- Total API pages: 10
- Nationality filter: India
- Seed: employee_etl_2026

The fixed API seed helps maintain a consistent generated dataset across repeated requests.

## Data Transformation

The pipeline extracts the following attributes from the nested JSON response:

| API Attribute | Target Column |
|---|---|
| login.uuid | emp_id |
| name.first + name.last | emp_name |
| login.username | emp_username |
| email | emp_email |
| location.city | city |
| location.street.name | street |
| location.country | country |
| dob.age | age |
| phone | phone |

The `company_name` and `catchphrase` fields are currently assigned NULL because the source API does not provide company information.

## Data Cleaning

Pandas is used to perform the following operations:

1. Remove duplicate employee records based on employee ID.
2. Remove records with missing employee IDs.
3. Trim unnecessary leading and trailing spaces from string columns.
4. Validate the resulting DataFrame before loading it into MySQL.

## MySQL Database Design

The project uses two MySQL tables.

### 1. employees

Stores the transformed employee information.

Important columns:

- emp_id (Primary Key)
- emp_name
- emp_username
- emp_email
- city
- street
- country
- age
- phone
- company_name
- catchphrase

### 2. etl_checkpoint

Maintains the progress of the ETL pipeline.

Important columns:

- pipeline_name
- seed
- last_successful_page
- records_loaded
- updated_at

The composite primary key consists of `pipeline_name` and `seed`.

## Key Features

### 1. API Retry Mechanism

The pipeline attempts an API request up to three times if a temporary request or response validation error occurs.

### 2. Logging

Python logging records:

- Pipeline execution status.
- API request attempts.
- Successful page extraction.
- Data transformation and cleaning.
- MySQL insertion status.
- Errors and exceptions.

Logs are written to `pipeline.log` and displayed in the terminal.

### 3. Duplicate Handling

MySQL's `ON DUPLICATE KEY UPDATE` clause prevents primary key conflicts by updating existing employee records when the same employee ID is encountered again.

### 4. Checkpoint-Based Recovery

The pipeline maintains the last successfully loaded API page in the `etl_checkpoint` table.

If a page fails, previously committed pages remain safe. The next execution resumes from the next unprocessed page.

### 5. Transaction Management

MySQL transactions ensure that employee records and their corresponding checkpoint updates are committed together.

If an insertion or checkpoint update fails, the transaction is rolled back.

## Project Structure

```text
python-api-to-mysql-etl-pipeline/
│
├── employee_etl.py
│
├── requirements.txt
│
├── .env.example
│
├── .gitignore
│
├── README.md
│
└── pipeline.log        # Generated at runtime
```

The actual `.env` file and virtual environment are excluded from GitHub.

## Installation and Setup

### Step 1: Clone the Repository

```bash
git clone https://github.com/YOUR_USERNAME/python-api-to-mysql-etl-pipeline.git
```

### Step 2: Navigate to the Project

```bash
cd python-api-to-mysql-etl-pipeline
```

### Step 3: Create a Virtual Environment

```bash
python -m venv venv
```

Activate it on Windows:

```bash
venv\Scripts\activate
```

### Step 4: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 5: Configure Environment Variables

Create a `.env` file in the project root.

Add the following configuration:

```text
API_SEED=employee_etl_2026
TARGET_TOTAL=10000
PAGE_SIZE=1000

DB_HOST=localhost
DB_USER=root
DB_PASSWORD=your_password
DB_NAME=employee_db
```

Replace the database credentials with your own MySQL configuration.

### Step 6: Create the MySQL Database

Execute the following query in MySQL Workbench:

```sql
CREATE DATABASE employee_db;
```

The Python pipeline creates the required tables automatically.

### Step 7: Execute the Pipeline

```bash
python employee_etl.py
```

## Data Validation

After successful execution, use the following SQL queries in MySQL Workbench.

### Check total employee records

```sql
SELECT COUNT(*)
FROM employees;
```

### View employee records

```sql
SELECT *
FROM employees
LIMIT 10;
```

### Check ETL checkpoint

```sql
SELECT *
FROM etl_checkpoint;
```

### Check duplicate employee IDs

```sql
SELECT emp_id, COUNT(*)
FROM employees
GROUP BY emp_id
HAVING COUNT(*) > 1;
```

## Future Enhancements

- Implement true incremental data ingestion using timestamps or source change tracking.
- Add automated data quality validation.
- Implement structured configuration management.
- Introduce unit testing using Pytest.
- Integrate the pipeline with Apache Airflow for scheduling and orchestration.
- Add Docker support for containerized execution.
- Implement monitoring and alerting for pipeline failures.
- Add data warehouse integration.

## Key Learning Outcomes

Through this project, I gained practical experience with:

- REST API integration and JSON processing.
- Python-based ETL development.
- Data transformation and cleaning using Pandas.
- Relational database operations using MySQL.
- Bulk data insertion and upsert operations.
- Logging and exception handling.
- API retry mechanisms.
- MySQL transaction management.
- Checkpoint-based pipeline recovery.
- Git and GitHub version control.

## Author

Stephin Sebastian

Data Engineering | Python | SQL | Pandas | MySQL

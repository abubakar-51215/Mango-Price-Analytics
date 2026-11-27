# Security Policy

## Reporting a Vulnerability

This is a university coursework project (CS-323 / CS323L Big Data Analytics,
Air University Multan Campus). If you find a security issue, please report it
by opening a GitHub issue in this repository or contacting the repository
owner. Please do not open a public issue with exploit details — describe the
problem and how to reproduce it, and it will be addressed as soon as possible.

## Scope

- The pipeline scripts in `code/` and the Streamlit dashboard in `dashboard/`
  are intended to run locally (WSL Ubuntu) against local services
  (HDFS, Spark, Hive, MongoDB, Kafka on `127.0.0.1`).
- No credentials, API keys, or secrets are stored in this repository.
  Service connections use local defaults only; never commit real credentials.
- The standalone HTML dashboard (`dashboard/*.html`) loads Plotly from a CDN
  and works entirely client-side on the embedded dataset.

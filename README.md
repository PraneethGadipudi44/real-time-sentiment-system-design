# Real-time Social Media Sentiment Analysis System Design

This repository contains my design for a real-time social media sentiment analysis system.

The goal of the system is to continuously collect posts from social platforms, process them in real time, run sentiment analysis, store both raw and enriched events, and expose live trends through dashboards and alerts.

## What is in this repository

- `sentiment_system_design.md` — the full architecture design document

## What the design covers

The document explains:

- the overall system architecture
- the main components in the pipeline
- the technology choices for each part
- a high-level Mermaid diagram showing data flow
- scalability and fault tolerance considerations
- latency concerns
- a monitoring and alerting strategy

## Main technologies proposed

The design uses the following stack:

- Python collectors for social media ingestion
- Apache Kafka for streaming ingestion
- Apache Flink for real-time stream processing
- FastAPI + Hugging Face Transformers for sentiment inference
- Elasticsearch for live analytics and search
- Amazon S3 for raw and historical storage
- Grafana for dashboards
- Prometheus + Alertmanager + OpenTelemetry for monitoring

## Why I chose this design

I wanted the system to be practical, scalable, and realistic.

Social media traffic is unpredictable, so I used a stream-first architecture where ingestion, processing, model inference, storage, and visualization are loosely coupled. That makes the system easier to scale and easier to recover when one part slows down or fails.

I also separated hot analytics storage from long-term storage because live dashboards and long-term retention usually have very different requirements.

## Architecture Style

The design follows an event-driven streaming approach.

Each incoming social media post is treated as an event:
1. collected from external APIs
2. pushed into Kafka
3. processed by Flink
4. scored by the sentiment service
5. stored in Elasticsearch and S3
6. shown in Grafana dashboards

## Document

You can read the full design here:

- `sentiment_system_design.md`

## Notes

This repository is focused on system design, not implementation code. The main deliverable is the architecture document itself.

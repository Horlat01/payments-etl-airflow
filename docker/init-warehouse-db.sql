-- Runs once when the Postgres container is first created.
-- Airflow's metadata DB is 'airflow'; analytics data lives in a separate 'warehouse' DB.
CREATE USER etl WITH PASSWORD 'etl';
CREATE DATABASE warehouse OWNER etl;

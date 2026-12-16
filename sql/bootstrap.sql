-- Run with an authorized provisioning role; grant the runtime role only required privileges.
CREATE DATABASE IF NOT EXISTS MEDIFLOW;
CREATE SCHEMA IF NOT EXISTS MEDIFLOW.RAW;
-- Runtime role needs warehouse usage, database/schema usage, and object creation rights
-- for RAW and dbt target schemas. Configure grants according to your environment.

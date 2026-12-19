-- Runs once on first start of the postgres container (POSTGRES_USER=app).
CREATE DATABASE orders OWNER app;
CREATE DATABASE inventory OWNER app;
CREATE DATABASE payments OWNER app;
CREATE DATABASE notifications OWNER app;

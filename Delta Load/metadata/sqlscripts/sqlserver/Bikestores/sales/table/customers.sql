CREATE DATABASE IF NOT EXISTS workspace;
CREATE DATABASE IF NOT EXISTS testing;
CREATE SCHEMA IF NOT EXISTS workspace.TERADATA_BIKESTORES_SCH;
CREATE SCHEMA IF NOT EXISTS testing.TERADATA_BIKESTORES_STG_SCH;
CREATE TABLE IF NOT EXISTS testing.TERADATA_BIKESTORES_STG_SCH.customers
(customer_id int,
first_name string,
last_name string,
phone string,
email string,
street string,
city string,
state string,
zip_code string,
LastModifiedDate timestamp); 

CREATE TABLE IF NOT EXISTS workspace.TERADATA_BIKESTORES_SCH.customers
(customer_id int,
first_name string,
last_name string,
phone string,
email string,
street string,
city string,
state string,
zip_code string,
LastModifiedDate timestamp, EDW_INSERTED_TIMESTAMP TIMESTAMP
, EDW_UPDATED_TIMESTAMP TIMESTAMP);


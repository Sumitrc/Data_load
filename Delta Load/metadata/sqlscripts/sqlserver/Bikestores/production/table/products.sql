CREATE DATABASE IF NOT EXISTS workspace;
CREATE DATABASE IF NOT EXISTS testing;
CREATE SCHEMA IF NOT EXISTS workspace.TERADATA_BIKESTORES_SCH;
CREATE SCHEMA IF NOT EXISTS testing.TERADATA_BIKESTORES_STG_SCH;
CREATE TABLE IF NOT EXISTS testing.TERADATA_BIKESTORES_STG_SCH.products
(product_id int,
product_name string,
brand_id int,
category_id int,
model_year smallint,
list_price float,
LastModifiedDate timestamp); 

CREATE TABLE IF NOT EXISTS workspace.TERADATA_BIKESTORES_SCH.products
(product_id int,
product_name string,
brand_id int,
category_id int,
model_year smallint,
list_price float,
LastModifiedDate timestamp, EDW_INSERTED_TIMESTAMP TIMESTAMP
, EDW_UPDATED_TIMESTAMP TIMESTAMP);


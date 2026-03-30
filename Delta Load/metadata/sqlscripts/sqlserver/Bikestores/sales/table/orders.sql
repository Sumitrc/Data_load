CREATE DATABASE IF NOT EXISTS workspace;
CREATE DATABASE IF NOT EXISTS testing;
CREATE SCHEMA IF NOT EXISTS workspace.TERADATA_BIKESTORES_SCH;
CREATE SCHEMA IF NOT EXISTS testing.TERADATA_BIKESTORES_STG_SCH;
CREATE TABLE IF NOT EXISTS testing.TERADATA_BIKESTORES_STG_SCH.orders
(order_id int,
customer_id int,
order_status None,
order_date None,
required_date None,
shipped_date None,
store_id int,
staff_id int,
LastModifiedDate timestamp); 

CREATE TABLE IF NOT EXISTS workspace.TERADATA_BIKESTORES_SCH.orders
(order_id int,
customer_id int,
order_status None,
order_date None,
required_date None,
shipped_date None,
store_id int,
staff_id int,
LastModifiedDate timestamp, EDW_INSERTED_TIMESTAMP TIMESTAMP
, EDW_UPDATED_TIMESTAMP TIMESTAMP);


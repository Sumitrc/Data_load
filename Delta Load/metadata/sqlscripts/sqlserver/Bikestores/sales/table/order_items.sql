CREATE DATABASE IF NOT EXISTS workspace;
CREATE DATABASE IF NOT EXISTS testing;
CREATE SCHEMA IF NOT EXISTS workspace.TERADATA_BIKESTORES_SCH;
CREATE SCHEMA IF NOT EXISTS testing.TERADATA_BIKESTORES_STG_SCH;
CREATE TABLE IF NOT EXISTS testing.TERADATA_BIKESTORES_STG_SCH.order_items
(order_id int,
item_id int,
product_id int,
quantity int,
list_price float,
discount float,
LastModifiedDate timestamp); 

CREATE TABLE IF NOT EXISTS workspace.TERADATA_BIKESTORES_SCH.order_items
(order_id int,
item_id int,
product_id int,
quantity int,
list_price float,
discount float,
LastModifiedDate timestamp, EDW_INSERTED_TIMESTAMP TIMESTAMP
, EDW_UPDATED_TIMESTAMP TIMESTAMP);


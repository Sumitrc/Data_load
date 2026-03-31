CREATE DATABASE IF NOT EXISTS workspace;
CREATE DATABASE IF NOT EXISTS testing;
CREATE SCHEMA IF NOT EXISTS workspace.TERADATA_BIKESTORES_SCH;
CREATE SCHEMA IF NOT EXISTS testing.TERADATA_BIKESTORES_STG_SCH;
CREATE TABLE IF NOT EXISTS testing.TERADATA_BIKESTORES_STG_SCH.staffs
(staff_id int,
first_name string,
last_name string,
email string,
phone string,
active None,
store_id int,
manager_id int,
LastModifiedDate timestamp); 

CREATE TABLE IF NOT EXISTS workspace.TERADATA_BIKESTORES_SCH.staffs
(staff_id int,
first_name string,
last_name string,
email string,
phone string,
active None,
store_id int,
manager_id int,
LastModifiedDate timestamp, EDW_INSERTED_TIMESTAMP TIMESTAMP
, EDW_UPDATED_TIMESTAMP TIMESTAMP);


CREATE DATABASE IF NOT EXISTS workspace;
CREATE DATABASE IF NOT EXISTS testing;
CREATE SCHEMA IF NOT EXISTS workspace.SQLSERVER__SCH;
CREATE SCHEMA IF NOT EXISTS testing.SQLSERVER__SCH;
CREATE TABLE IF NOT EXISTS testing.SQLSERVER__SCH.tblBooks
(Id int,
Auhthor_id int,
Price int,
Edition int,
LastModifiedDate timestamp); 

CREATE TABLE IF NOT EXISTS workspace.SQLSERVER__SCH.tblBooks
(Id int,
Auhthor_id int,
Price int,
Edition int,
LastModifiedDate timestamp, EDW_INSERTED_TIMESTAMP TIMESTAMP
, EDW_UPDATED_TIMESTAMP TIMESTAMP);


from src.connections import sap_sapsqlserver_connection
from src.data_extraction import query_execution

def source_metadata(sourc_platform, config_path):
    if sourc_platform == "sapsqlserver":

        connection = sap_sapsqlserver_connection(config_path)
        
        query = """    SELECT 
    tc.TABLE_SCHEMA,
    tc.TABLE_NAME,
    STUFF((
            SELECT ', ' + kcu.COLUMN_NAME
            FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
            WHERE 
                kcu.CONSTRAINT_NAME = tc.CONSTRAINT_NAME
                AND kcu.TABLE_SCHEMA = tc.TABLE_SCHEMA
                AND kcu.TABLE_NAME = tc.TABLE_NAME
            ORDER BY kcu.ORDINAL_POSITION
            FOR XML PATH(''), TYPE
        ).value('.', 'NVARCHAR(MAX)'), 1, 2, '') AS PRIMARY_KEY_COLUMNS
    FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
    WHERE 
        tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
    
        -- remove generated tables
        AND tc.TABLE_NAME NOT LIKE '/%'
    
        -- remove technical SAP tables
        AND tc.TABLE_NAME NOT LIKE 'RS%'
        AND tc.TABLE_NAME NOT LIKE 'TBT%'
        AND tc.TABLE_NAME NOT LIKE 'TMP%'
    
        -- focus on business modules
        AND (
            tc.TABLE_NAME LIKE 'BK%'
            OR tc.TABLE_NAME LIKE 'VB%'
            OR tc.TABLE_NAME LIKE 'MA%'
            OR tc.TABLE_NAME LIKE 'MK%'
            OR tc.TABLE_NAME LIKE 'MS%'
            OR tc.TABLE_NAME LIKE 'CO%'
            OR tc.TABLE_NAME LIKE 'PA%'
        )
    
    GROUP BY 
        tc.TABLE_SCHEMA,
        tc.TABLE_NAME,
        tc.CONSTRAINT_NAME
    ORDER BY 
        tc.TABLE_SCHEMA,
        tc.TABLE_NAME;
            """
        
        df = query_execution(connection, "sapsqlserver", query)
        connection.close()
        return df
    return None

        

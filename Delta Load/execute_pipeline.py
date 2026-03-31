# batching checksum
from elt.src.incr_load import incremental_load_sqlserver_to_s3
incremental_load_sqlserver_to_s3("sqlserver", "aws","snowflake")

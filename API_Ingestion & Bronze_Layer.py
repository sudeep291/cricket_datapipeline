# Databricks notebook source
# DBTITLE 1,import the required libraries
import requests
import json
from pyspark.sql.functions import *
from pyspark.sql.types import *


# COMMAND ----------

# DBTITLE 1,create catalog,schema,volume
spark.sql('CREATE catalog if not EXISTS workspace')
spark.sql('create schema if not exists workspace.default')
spark.sql('create volume if not exists workspace.default.cricket_data_pipeline')
base_path='/Volumes/workspace/default/cricket_data_pipeline'

# COMMAND ----------

# DBTITLE 1,calling the cricket_api
API_KEY='0b46dc1c-5771-4a7b-9e30-5331e882d532'
api_url=f"https://api.cricapi.com/v1/countries?apikey={API_KEY}&offset=0"

response=requests.get(api_url)
data=response.json()

response.raise_for_status()

print(data.keys())

# COMMAND ----------

# DBTITLE 1,print the data
print(json.dumps(data,indent=2)[:1000
                                ])

# COMMAND ----------

# DBTITLE 1,save the raw data
file_path=f"{base_path}/cricket_raw_data.json"
with open(file_path,'w') as file:
    json.dump(data,file)
print('The raw api data is saved in the path :',file_path)    

# COMMAND ----------

# DBTITLE 1,create bronze_layer DataFrame or Table
bronze_data=[{
    
        "source-api":api_url,
        "raw_json": json.dumps(data),
        "ingestion_time":None
    
}]


bronze_schema=StructType([
    StructField('source-api',StringType()),
    StructField('raw_json',StringType()),
    StructField('ingestion_time',TimestampType())
])


# create dataFrame
bronze_df=spark.createDataFrame(bronze_data,bronze_schema)\
    .withColumn('ingestion_time',current_timestamp())


display(bronze_df)

# COMMAND ----------

# DBTITLE 1,Save the data as Table
bronze_df.write.mode('overwrite')\
    .format('delta')\
        .saveAsTable('workspace.default.cricket_bronze_data')
print('bronze data is created succcessfully')        

# COMMAND ----------

# DBTITLE 1,check the table
spark.sql('Show tables').display()

import dlt
from pyspark.sql.functions import *
# Transfomraing sales data

@dlt.view(

    name = "sales_enr_view"
)

def sales_enr_view():

    df= spark.readStream.table("sales_stg")
    df = df.withColumn("total_amount", col("quantity") * col("amount"))

    return df

# creating destination silver table

dlt.create_streaming_table(

name = "sales_enr"

)

dlt.create_auto_cdc_flow (

    target = "sales_enr",
  source = "sales_enr_view",
  keys = ["sales_id"],
  sequence_by = "sale_timestamp",
  apply_as_deletes = None,
  apply_as_truncates = None,
  except_column_list = None,
  stored_as_scd_type = 1
)



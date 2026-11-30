import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *
# Transfomraing products data

@dlt.view(

    name = "products_enr_view"
)

def products_enr_view():

    df= spark.readStream.table("products_stg")
    df = df.withColumn("price", col("price").cast(IntegerType()))


    return df

# creating destination silver table

dlt.create_streaming_table(

name = "products_enr"

)

dlt.create_auto_cdc_flow (

    target = "products_enr",
  source = "products_enr_view",
  keys = ["product_id"],
  sequence_by = "last_updated",
  apply_as_deletes = None,
  apply_as_truncates = None,
  except_column_list = None,
  stored_as_scd_type = 1
)



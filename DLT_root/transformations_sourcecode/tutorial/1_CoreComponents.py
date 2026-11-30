
# import dlt

# # Creating Streaming Table


# @dlt.table(

#     name = "first_dtream_table"
# )

# def first_dtream_table () :
#     df = spark.readStream.table("dltravi.source.orders")
#     return df

# # Create Materiliazed view

# @dlt.table(
#     name = "first_mat_view"
# )

# def first_mat_view():
#     df = spark.read.table("dltravi.source.orders")
#     return df


# # Create Batch View

# @dlt.view(
#     name = "first_batch_view"
# )

# def first_batch_view():
#     df = spark.read.table("dltravi.source.orders")
#     return df

# # Create Streaming View

# @dlt.view(
#     name = "first_stream_view"
# )

# def first_stream_view():
#     df = spark.readStream.table("dltravi.source.orders")
#     return df

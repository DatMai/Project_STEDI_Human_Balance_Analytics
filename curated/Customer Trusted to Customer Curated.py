import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node Customer Trusted
CustomerTrusted_node1733767013920 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://datmhpbucket/customer/trusted/"], "recurse": True}, transformation_ctx="CustomerTrusted_node1733767013920")

# Script generated for node Accelerometer Trusted
AccelerometerTrusted_node1733767016551 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://datmhpbucket/accelerometer/trusted/"], "recurse": True}, transformation_ctx="AccelerometerTrusted_node1733767016551")

# Script generated for node Join
Join_node1733767103063 = Join.apply(frame1=CustomerTrusted_node1733767013920, frame2=AccelerometerTrusted_node1733767016551, keys1=["email"], keys2=["user"], transformation_ctx="Join_node1733767103063")

# Script generated for node Drop Fields and Drop Duplicates
SqlQuery4740 = '''
select distinct customerName, email, phone, birthday, serialNumber, 
registrationDate, lastUpdateDate, shareWithResearchAsOfDate, 
shareWithPublicAsOfDate, shareWithFriendsAsOfDate from myDataSource

'''
DropFieldsandDropDuplicates_node1733767196803 = sparkSqlQuery(glueContext, query = SqlQuery4740, mapping = {"myDataSource":Join_node1733767103063}, transformation_ctx = "DropFieldsandDropDuplicates_node1733767196803")

# Script generated for node Customer Curated
EvaluateDataQuality().process_rows(frame=DropFieldsandDropDuplicates_node1733767196803, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1733766422503", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
CustomerCurated_node1733767256415 = glueContext.getSink(path="s3://datmhpbucket/customer/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="CustomerCurated_node1733767256415")
CustomerCurated_node1733767256415.setCatalogInfo(catalogDatabase="stedi",catalogTableName="customer_curated")
CustomerCurated_node1733767256415.setFormat("json")
CustomerCurated_node1733767256415.writeFrame(DropFieldsandDropDuplicates_node1733767196803)
job.commit()
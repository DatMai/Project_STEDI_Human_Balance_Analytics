import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality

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

# Script generated for node Accelerometer Landing
AccelerometerLanding_node1733764804537 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://datmhpbucket/accelerometer/landing/"], "recurse": True}, transformation_ctx="AccelerometerLanding_node1733764804537")

# Script generated for node Customer Trusted
CustomerTrusted_node1733765095246 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://datmhpbucket/customer/trusted/"], "recurse": True}, transformation_ctx="CustomerTrusted_node1733765095246")

# Script generated for node Join
Join_node1733765336409 = Join.apply(frame1=AccelerometerLanding_node1733764804537, frame2=CustomerTrusted_node1733765095246, keys1=["user"], keys2=["email"], transformation_ctx="Join_node1733765336409")

# Script generated for node Drop Fields
DropFields_node1733765453671 = DropFields.apply(frame=Join_node1733765336409, paths=["email", "phone", "customername", "birthday", "serialnumber", "registrationdate", "lastupdatedate", "sharewithresearchasofdate", "sharewithpublicasofdate", "sharewithfriendsasofdate"], transformation_ctx="DropFields_node1733765453671")

# Script generated for node Accelerometer Trusted
EvaluateDataQuality().process_rows(frame=DropFields_node1733765453671, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1733763725788", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AccelerometerTrusted_node1733764865580 = glueContext.getSink(path="s3://datmhpbucket/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AccelerometerTrusted_node1733764865580")
AccelerometerTrusted_node1733764865580.setCatalogInfo(catalogDatabase="stedi",catalogTableName="accelerometer_trusted")
AccelerometerTrusted_node1733764865580.setFormat("json")
AccelerometerTrusted_node1733764865580.writeFrame(DropFields_node1733765453671)
job.commit()
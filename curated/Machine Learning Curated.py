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

# Script generated for node Accelerometer Trusted
AccelerometerTrusted_node1733770929518 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://datmhpbucket/accelerometer/trusted/"], "recurse": True}, transformation_ctx="AccelerometerTrusted_node1733770929518")

# Script generated for node Step Trainer Trusted
StepTrainerTrusted_node1733770958753 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://datmhpbucket/step_trainer/trusted/"], "recurse": True}, transformation_ctx="StepTrainerTrusted_node1733770958753")

# Script generated for node SQL Query
SqlQuery4764 = '''
select s.sensorreadingtime, s.serialnumber, s.distancefromobject, a.user, a.x, a.y, a.z
from a
join s on a.timestamp = s.sensorreadingtime
'''
SQLQuery_node1733771447159 = sparkSqlQuery(glueContext, query = SqlQuery4764, mapping = {"a":AccelerometerTrusted_node1733770929518, "s":StepTrainerTrusted_node1733770958753}, transformation_ctx = "SQLQuery_node1733771447159")

# Script generated for node Machine Learning Curated
EvaluateDataQuality().process_rows(frame=SQLQuery_node1733771447159, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1733770396180", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
MachineLearningCurated_node1733771873195 = glueContext.getSink(path="s3://datmhpbucket/machine_learning/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="MachineLearningCurated_node1733771873195")
MachineLearningCurated_node1733771873195.setCatalogInfo(catalogDatabase="stedi",catalogTableName="machine_learning_curated")
MachineLearningCurated_node1733771873195.setFormat("json")
MachineLearningCurated_node1733771873195.writeFrame(SQLQuery_node1733771447159)
job.commit()
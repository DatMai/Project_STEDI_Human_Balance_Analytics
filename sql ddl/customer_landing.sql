CREATE EXTERNAL TABLE IF NOT EXISTS `stedi`.`customer_landing` (
  `customername` string,
  `email` string,
  `phone` string,
  `birthday` string,
  `serialnumber` string,
  `registrationdate` bigint,
  `lastupdatedate` bigint,
  `sharewithresearchasofdate` bigint,
  `sharewithpublicasofdate` bigint,
  `sharewithfriendsasofdate` bigint
) ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH
  SERDEPROPERTIES (
    'case.insensitive' = 'TRUE',
    'dots.in.keys' = 'FALSE',
    'ignore.malformed.json' = 'FALSE',
    'mapping' = 'TRUE'
  ) STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat' LOCATION 's3://datmhpbucket/customer/landing/' TBLPROPERTIES ('classification' = 'json')
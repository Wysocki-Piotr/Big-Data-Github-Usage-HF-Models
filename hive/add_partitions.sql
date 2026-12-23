-- Registers partitions that NiFi added on HDFS since the last run
MSCK REPAIR TABLE raw.gh_events;
MSCK REPAIR TABLE raw.hf_snapshots;

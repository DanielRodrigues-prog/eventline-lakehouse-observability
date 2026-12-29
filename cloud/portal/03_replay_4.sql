SET NOCOUNT ON;
SET XACT_ABORT ON;
IF DB_NAME() IN ('master','tempdb','model','msdb') THROW 51000,'Refusing a system database',1;
IF OBJECT_ID('obs.ingest_batch','P') IS NULL OR OBJECT_ID('obs.verify_warehouse','P') IS NULL
 THROW 51100,'Install Eventline schema in the approved dedicated demo database first',1;


IF (SELECT COUNT_BIG(*) FROM obs.batch_manifest)<>4 THROW 51103,'Unexpected manifest state; do not rerun or reset',1;
IF NOT EXISTS(SELECT 1 FROM obs.batch_manifest WHERE sha256='2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99') THROW 51104,'Required earlier synthetic batch not present',1;
IF NOT EXISTS(SELECT 1 FROM obs.batch_manifest WHERE sha256='4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096') THROW 51104,'Required earlier synthetic batch not present',1;
IF NOT EXISTS(SELECT 1 FROM obs.batch_manifest WHERE sha256='54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8') THROW 51104,'Required earlier synthetic batch not present',1;
IF NOT EXISTS(SELECT 1 FROM obs.batch_manifest WHERE sha256='6516c3d346a621eb15cc0b8dab26fde3690e92de4c08cdbb1b6d35519640dfe5') THROW 51104,'Required earlier synthetic batch not present',1;
IF (SELECT COUNT_BIG(*) FROM obs.pipeline_run)<>7 THROW 51105,'Unexpected run history; inspect prior partial run',1;
IF NOT EXISTS(SELECT 1 FROM obs.batch_manifest WHERE sha256='6516c3d346a621eb15cc0b8dab26fde3690e92de4c08cdbb1b6d35519640dfe5') THROW 51108,'Exact replay source missing',1;
DECLARE @beforeR4 bigint=COALESCE((SELECT MAX(run_id) FROM obs.pipeline_run),0);
DROP TABLE IF EXISTS #eventline_input;
CREATE TABLE #eventline_input(
 line_number int PRIMARY KEY,raw_bytes varbinary(max) NOT NULL,errors_json nvarchar(max),
 event_id varchar(80),full_hash char(64),semantic_hash char(64),line_id varchar(80),
 source_version int,order_id varchar(80),customer_id varchar(80),product_id varchar(80),
 event_time char(20),order_created_at char(20),channel varchar(15),region varchar(2),status varchar(12),
 quantity int,unit_price_cents bigint,discount_cents bigint);
INSERT #eventline_input (line_number,raw_bytes,errors_json,event_id,full_hash,semantic_hash,line_id,source_version,order_id,customer_id,product_id,event_time,order_created_at,channel,region,status,quantity,unit_price_cents,discount_cents) VALUES
(1,0x7b22626164223a0a,N'["invalid_json"]',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
(2,0x7b226576656e745f6964223a224556542d4d495353494e47222c22736368656d615f76657273696f6e223a317d0a,N'["missing:channel","missing:customer_id","missing:discount_cents","missing:event_time","missing:line_id","missing:order_created_at","missing:order_id","missing:product_id","missing:quantity","missing:region","missing:source_version","missing:status","missing:unit_price_cents"]',N'EVT-MISSING',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL);
IF (SELECT COUNT(*) FROM #eventline_input)<>2 THROW 51110,'Stage row count mismatch',1;
DECLARE @payloadR4 varbinary(max)=0x,@iR4 int=1,@sizeR4 bigint=54;
WHILE @iR4<=2 BEGIN
 SELECT @payloadR4=@payloadR4+raw_bytes FROM #eventline_input WHERE line_number=@iR4;
 SET @iR4+=1;
END;
IF DATALENGTH(@payloadR4)<>@sizeR4 OR LOWER(CONVERT(varchar(64),HASHBYTES('SHA2_256',@payloadR4),2))<>'6516c3d346a621eb15cc0b8dab26fde3690e92de4c08cdbb1b6d35519640dfe5'
 THROW 51111,'Stage bytes/hash differ from the independently generated JSONL',1;
EXEC obs.ingest_batch @name=N'04_corrections_and_faults.jsonl',@sha='6516c3d346a621eb15cc0b8dab26fde3690e92de4c08cdbb1b6d35519640dfe5',@byte_count=54,@budget=0.02;
IF NOT EXISTS(SELECT 1 FROM obs.pipeline_run WHERE run_id>@beforeR4 AND batch_name=N'04_corrections_and_faults.jsonl' AND sha256=N'6516c3d346a621eb15cc0b8dab26fde3690e92de4c08cdbb1b6d35519640dfe5' AND status=N'skipped' AND read_rows=0 AND inserted_versions=0 AND updated_lines=0 AND exact_duplicates=0 AND semantic_duplicates=0 AND stale_versions=0 AND late_arrivals=0 AND quarantined=0 AND mart_groups_rebuilt=0)
 THROW 51106,'Projected run did not match exact local metrics; stop and inspect',1;
IF (SELECT COUNT(*) FROM obs.pipeline_run WHERE run_id>@beforeR4)<>1
 THROW 51107,'Unexpected number of new run rows; stop and inspect',1;
IF (SELECT COUNT(*) FROM obs.batch_manifest)<>4 THROW 51112,'Manifest count mismatch after execution',1;
DROP TABLE #eventline_input;

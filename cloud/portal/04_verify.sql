SET NOCOUNT ON;
SET XACT_ABORT ON;
IF DB_NAME() IN ('master','tempdb','model','msdb') THROW 51000,'Refusing a system database',1;


IF OBJECT_ID('obs.ingest_batch','P') IS NULL OR OBJECT_ID('obs.verify_warehouse','P') IS NULL
 THROW 51100,'Install Eventline schema in the approved dedicated demo database first',1;


DECLARE @issues TABLE(problem varchar(100));
INSERT @issues EXEC obs.verify_warehouse;
IF EXISTS(SELECT 1 FROM @issues) THROW 51200,'Azure reconciliation procedure returned one or more issues',1;

DECLARE @expected_counts TABLE(bronze_deliveries bigint,silver_versions bigint,quarantined bigint,current_lines bigint,mart_groups bigint,committed_batches bigint,duplicates bigint,stale bigint);
INSERT @expected_counts VALUES
(57,54,2,20,13,4,1,1);


IF EXISTS(SELECT * FROM @expected_counts EXCEPT SELECT
 (SELECT COUNT_BIG(*) FROM bronze.delivery),
 (SELECT COUNT_BIG(*) FROM silver.version_history),
 (SELECT COUNT_BIG(*) FROM bronze.quarantine),
 (SELECT COUNT_BIG(*) FROM gold.fact_order_line),
 (SELECT COUNT_BIG(*) FROM gold.mart_daily_channel_region),
 (SELECT COUNT_BIG(*) FROM obs.batch_manifest),
 (SELECT COUNT_BIG(*) FROM bronze.delivery WHERE disposition='duplicate'),
 (SELECT COUNT_BIG(*) FROM bronze.delivery WHERE disposition='stale')) OR EXISTS(SELECT
 (SELECT COUNT_BIG(*) FROM bronze.delivery),
 (SELECT COUNT_BIG(*) FROM silver.version_history),
 (SELECT COUNT_BIG(*) FROM bronze.quarantine),
 (SELECT COUNT_BIG(*) FROM gold.fact_order_line),
 (SELECT COUNT_BIG(*) FROM gold.mart_daily_channel_region),
 (SELECT COUNT_BIG(*) FROM obs.batch_manifest),
 (SELECT COUNT_BIG(*) FROM bronze.delivery WHERE disposition='duplicate'),
 (SELECT COUNT_BIG(*) FROM bronze.delivery WHERE disposition='stale') EXCEPT SELECT * FROM @expected_counts)
 THROW 51201,'Cloud expected_counts differ from SQLite reference',1;


DECLARE @expected_totals TABLE(distinct_orders bigint,booked_revenue_cents bigint,delivered_lines bigint,cancelled_lines bigint);
INSERT @expected_totals VALUES
(13,2908782,13,1);


IF EXISTS(SELECT * FROM @expected_totals EXCEPT SELECT COUNT_BIG(DISTINCT order_id),COALESCE(SUM(booked_revenue_cents),0),
 COALESCE(SUM(CAST(CASE WHEN status='delivered' THEN 1 ELSE 0 END AS bigint)),0),
 COALESCE(SUM(CAST(CASE WHEN status='cancelled' THEN 1 ELSE 0 END AS bigint)),0)
 FROM gold.fact_order_line) OR EXISTS(SELECT COUNT_BIG(DISTINCT order_id),COALESCE(SUM(booked_revenue_cents),0),
 COALESCE(SUM(CAST(CASE WHEN status='delivered' THEN 1 ELSE 0 END AS bigint)),0),
 COALESCE(SUM(CAST(CASE WHEN status='cancelled' THEN 1 ELSE 0 END AS bigint)),0)
 FROM gold.fact_order_line EXCEPT SELECT * FROM @expected_totals)
 THROW 51202,'Cloud expected_totals differ from SQLite reference',1;


DECLARE @expected_mart TABLE(date_key char(10),channel varchar(15),region varchar(2),line_count bigint,distinct_orders bigint,booked_lines bigint,fulfilled_lines bigint,cancelled_lines bigint,booked_units bigint,booked_revenue_cents bigint);
INSERT @expected_mart VALUES
(N'2026-01-01',N'app',N'SE',2,1,1,0,0,1,9711),
(N'2026-01-01',N'web',N'SE',1,1,1,1,0,1,107692),
(N'2026-01-05',N'web',N'NE',1,1,1,0,0,2,213200),
(N'2026-01-06',N'app',N'SE',2,1,2,2,0,2,314978),
(N'2026-01-09',N'app',N'NE',1,1,1,0,0,2,410646),
(N'2026-01-10',N'app',N'S',3,1,2,2,0,3,405204),
(N'2026-01-10',N'marketplace',N'CO',1,1,1,1,0,1,134832),
(N'2026-01-11',N'app',N'SE',1,1,1,1,0,1,126132),
(N'2026-01-15',N'marketplace',N'N',1,1,1,1,0,3,604929),
(N'2026-01-17',N'app',N'SE',4,1,4,4,0,6,539372),
(N'2026-01-19',N'web',N'SE',1,1,0,0,0,0,0),
(N'2026-01-22',N'web',N'NE',1,1,1,1,0,1,42086),
(N'2026-01-30',N'app',N'SE',1,1,0,0,1,0,0);


IF EXISTS(SELECT * FROM @expected_mart EXCEPT SELECT date_key,channel,region,line_count,distinct_orders,booked_lines,fulfilled_lines,cancelled_lines,booked_units,booked_revenue_cents FROM gold.mart_daily_channel_region) OR EXISTS(SELECT date_key,channel,region,line_count,distinct_orders,booked_lines,fulfilled_lines,cancelled_lines,booked_units,booked_revenue_cents FROM gold.mart_daily_channel_region EXCEPT SELECT * FROM @expected_mart)
 THROW 51203,'Cloud mart rows differ from SQLite reference',1;


DECLARE @expected_runs TABLE(seq bigint,batch_name nvarchar(260),sha256 char(64),status varchar(10),read_rows bigint,inserted_versions bigint,updated_lines bigint,exact_duplicates bigint,semantic_duplicates bigint,stale_versions bigint,late_arrivals bigint,quarantined bigint,mart_groups_rebuilt bigint);
INSERT @expected_runs VALUES
(1,N'01_initial.jsonl',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',N'ok',20,20,20,0,0,0,0,0,13),
(2,N'02_updates.jsonl',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',N'ok',17,17,17,0,0,0,16,0,12),
(3,N'03_late_and_retry.jsonl',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',N'ok',18,17,16,1,0,1,17,0,11),
(4,N'04_corrections_and_faults.jsonl',N'6516c3d346a621eb15cc0b8dab26fde3690e92de4c08cdbb1b6d35519640dfe5',N'warning',2,0,0,0,0,0,0,2,0),
(5,N'01_initial.jsonl',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',N'skipped',0,0,0,0,0,0,0,0,0),
(6,N'02_updates.jsonl',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',N'skipped',0,0,0,0,0,0,0,0,0),
(7,N'03_late_and_retry.jsonl',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',N'skipped',0,0,0,0,0,0,0,0,0),
(8,N'04_corrections_and_faults.jsonl',N'6516c3d346a621eb15cc0b8dab26fde3690e92de4c08cdbb1b6d35519640dfe5',N'skipped',0,0,0,0,0,0,0,0,0);


IF EXISTS(SELECT * FROM @expected_runs EXCEPT SELECT ROW_NUMBER() OVER(ORDER BY run_id),batch_name,sha256,status,read_rows,inserted_versions,updated_lines,exact_duplicates,semantic_duplicates,stale_versions,late_arrivals,quarantined,mart_groups_rebuilt FROM obs.pipeline_run) OR EXISTS(SELECT ROW_NUMBER() OVER(ORDER BY run_id),batch_name,sha256,status,read_rows,inserted_versions,updated_lines,exact_duplicates,semantic_duplicates,stale_versions,late_arrivals,quarantined,mart_groups_rebuilt FROM obs.pipeline_run EXCEPT SELECT * FROM @expected_runs)
 THROW 51204,'Cloud run and replay metrics differ from SQLite reference',1;


DECLARE @expected_facts TABLE(line_id varchar(80) COLLATE Latin1_General_100_BIN2,source_version bigint,order_id varchar(80) COLLATE Latin1_General_100_BIN2,customer_id varchar(80) COLLATE Latin1_General_100_BIN2,product_id varchar(80) COLLATE Latin1_General_100_BIN2,date_key char(10),channel varchar(15),region varchar(2),status varchar(12),quantity bigint,gross_cents bigint,discount_cents bigint,booked_revenue_cents bigint);
INSERT @expected_facts VALUES
(N'LIN-000001',1,N'ORD-000001',N'CUS-000002',N'SKU-002',N'2026-01-01',N'app',N'SE',N'placed',2,471558,47155,0),
(N'LIN-000002',3,N'ORD-000001',N'CUS-000002',N'SKU-003',N'2026-01-01',N'app',N'SE',N'shipped',1,9711,0,9711),
(N'LIN-000003',4,N'ORD-000002',N'CUS-000009',N'SKU-004',N'2026-01-01',N'web',N'SE',N'delivered',1,119657,11965,107692),
(N'LIN-000004',4,N'ORD-000003',N'CUS-000006',N'SKU-005',N'2026-01-06',N'app',N'SE',N'delivered',1,101495,0,101495),
(N'LIN-000005',4,N'ORD-000003',N'CUS-000006',N'SKU-006',N'2026-01-06',N'app',N'SE',N'delivered',1,213483,0,213483),
(N'LIN-000006',2,N'ORD-000004',N'CUS-000006',N'SKU-007',N'2026-01-30',N'app',N'SE',N'cancelled',1,186599,0,0),
(N'LIN-000007',4,N'ORD-000005',N'CUS-000007',N'SKU-008',N'2026-01-10',N'marketplace',N'CO',N'delivered',1,168540,33708,134832),
(N'LIN-000008',4,N'ORD-000006',N'CUS-000002',N'SKU-009',N'2026-01-22',N'web',N'NE',N'delivered',1,46762,4676,42086),
(N'LIN-000009',3,N'ORD-000007',N'CUS-000006',N'SKU-010',N'2026-01-09',N'app',N'NE',N'shipped',2,410646,0,410646),
(N'LIN-000010',4,N'ORD-000008',N'CUS-000006',N'SKU-011',N'2026-01-11',N'app',N'SE',N'delivered',1,132770,6638,126132),
(N'LIN-000011',3,N'ORD-000009',N'CUS-000007',N'SKU-012',N'2026-01-05',N'web',N'NE',N'shipped',2,213200,0,213200),
(N'LIN-000012',4,N'ORD-000010',N'CUS-000002',N'SKU-013',N'2026-01-17',N'app',N'SE',N'delivered',1,43838,8767,35071),
(N'LIN-000013',4,N'ORD-000010',N'CUS-000002',N'SKU-014',N'2026-01-17',N'app',N'SE',N'delivered',1,158108,7905,150203),
(N'LIN-000014',4,N'ORD-000010',N'CUS-000002',N'SKU-015',N'2026-01-17',N'app',N'SE',N'delivered',2,9818,1472,8346),
(N'LIN-000015',4,N'ORD-000010',N'CUS-000002',N'SKU-016',N'2026-01-17',N'app',N'SE',N'delivered',2,406766,61014,345752),
(N'LIN-000016',4,N'ORD-000011',N'CUS-000005',N'SKU-017',N'2026-01-15',N'marketplace',N'N',N'delivered',3,604929,0,604929),
(N'LIN-000017',4,N'ORD-000012',N'CUS-000006',N'SKU-018',N'2026-01-10',N'app',N'S',N'delivered',2,286588,57317,229271),
(N'LIN-000018',1,N'ORD-000012',N'CUS-000006',N'SKU-019',N'2026-01-10',N'app',N'S',N'placed',1,129985,0,0),
(N'LIN-000019',4,N'ORD-000012',N'CUS-000006',N'SKU-020',N'2026-01-10',N'app',N'S',N'delivered',1,219916,43983,175933),
(N'LIN-000020',1,N'ORD-000013',N'CUS-000002',N'SKU-021',N'2026-01-19',N'web',N'SE',N'placed',3,424635,84927,0);


IF EXISTS(SELECT * FROM @expected_facts EXCEPT SELECT line_id,source_version,order_id,customer_id,product_id,date_key,channel,region,status,quantity,gross_cents,discount_cents,booked_revenue_cents FROM gold.fact_order_line) OR EXISTS(SELECT line_id,source_version,order_id,customer_id,product_id,date_key,channel,region,status,quantity,gross_cents,discount_cents,booked_revenue_cents FROM gold.fact_order_line EXCEPT SELECT * FROM @expected_facts)
 THROW 51205,'Cloud current facts differ from SQLite reference',1;


DECLARE @expected_registry TABLE(event_id varchar(80) COLLATE Latin1_General_100_BIN2,payload_hash char(64),source_sha char(64),line_number int);
INSERT @expected_registry VALUES
(N'EVT-000001-1',N'32c20e66e5daedd374e47151b34d7396280d688efc7469db0e6f066c5766eec3',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',4),
(N'EVT-000002-1',N'5f83eb2cf7fc4a7d0513f9159b7b60fe8be69a01c3bc612dde737fcbc72a6d09',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',1),
(N'EVT-000002-2',N'8b8c7f1a26af819a65583d8901a527bcfde610fec3852f577c937a8de2f23355',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',15),
(N'EVT-000002-3',N'650b3edcd4fdd5c4c4cc941e1d13e7b58a7cde3dc69b2ea1b91d4a26b509e276',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',3),
(N'EVT-000003-1',N'a8bed08b5328fce3736fc2aef434d69c76cc0ec2c865f13a5ae083b2e3267e4d',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',2),
(N'EVT-000003-2',N'056b116780dac971f46db1c7d24d9ec17f53a97eede756b69324817af4e38b7e',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',8),
(N'EVT-000003-4',N'243408413d3572a907df6f64c6e6f78daf6f29b4191d83b23973eac4837e2560',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',4),
(N'EVT-000004-1',N'6ba533751862e858c59aa2fa312d2a9b24ab42dec055d4ac3e398a1bbf1629ba',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',15),
(N'EVT-000004-2',N'48f9ae333b9f6f6dc7e11296356edab85cb126340a59a4d8108577b42f991fe3',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',17),
(N'EVT-000004-4',N'687f682ac3ee73461e098012c4e0ee70e945d92cf8ef0c44dd35698ea3936afc',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',17),
(N'EVT-000005-1',N'0e3b21676e55fd3f8633e0c1a278973b14b2a6fb61aaa20112099b851d102e15',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',10),
(N'EVT-000005-2',N'a0dd8188d3ea644df696b8b0df96f489e5084d45bd466a55398d406625b24bbf',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',12),
(N'EVT-000005-4',N'06cf8247be220bc66d6c026decb01644aaa93946a7239508b33e1537e0e54360',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',12),
(N'EVT-000006-1',N'590a3629ba100318d3ba4925e8826cadcd2c2768253dc7fba2f120c57be70ddd',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',18),
(N'EVT-000006-2',N'5e9afaf788b60480137639c7ebf24c43a7e363da3691ff05a4884164d8d8c9fe',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',3),
(N'EVT-000007-1',N'343d6cd0d7e51a484d614aae67e8996683559ae8ffc6e476688bf5f04647081f',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',9),
(N'EVT-000007-2',N'2507221dc23f36658494458be3671671aeca92af96b3ebf72197bd422ad85a2b',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',7),
(N'EVT-000007-4',N'e6958b5c684f2d9152653aab644303553ca13c1009f74608986e1de3fca317a0',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',15),
(N'EVT-000008-1',N'2942d3e2339c692c879d552a3461cc594c6dde513999baa6c1238e9f9e70ae02',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',3),
(N'EVT-000008-2',N'31592ce5f4dddf9c652f29969deb8925db65178ba9a2e7b8a06caf3ba98e9f8b',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',6),
(N'EVT-000008-4',N'8428225b55a3023f04e3f0340ae53e81b5d78e8325d70abf9011a7ce1ea76d97',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',5),
(N'EVT-000009-1',N'60faea024857dab4e1663a78fbdc6a16a2babcee1af4d70622bc5efb59e4995a',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',17),
(N'EVT-000009-2',N'6b54d21ce8d6ca0d6beacfb69c73353d7bae64b14cf18851517c007f61def0de',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',4),
(N'EVT-000009-3',N'03864437e1ec42ac918618abdbddea89112f49948cd3ea93a9dfa7339552361c',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',7),
(N'EVT-000010-1',N'5e51ccdb07a713db5c69c38db806f19dbad95d13bd2d5817766f8e02787c73d2',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',6),
(N'EVT-000010-2',N'baf40f12e397a0673e2067c839d95207365340967ceb1fc24f0a3e2d634cb7c8',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',13),
(N'EVT-000010-4',N'a64a525d8d91c515b6765b7f6cc2bace1f4205a5ab1121c9c2f2f206162a1aea',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',16),
(N'EVT-000011-1',N'ae728ee3cadeef9697309a9736f3471411e4163156e9b8c8f320488dad327bf1',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',7),
(N'EVT-000011-2',N'14f05058ca71c3e16f1ad9069ac849ab90da5a501db92cfde794c3ef9e1d4533',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',14),
(N'EVT-000011-3',N'3f7bfaad7f13aee35e5b7531171d4d16ec593822a00d2d815f42f02394350b72',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',11),
(N'EVT-000012-1',N'752bd7afd1ec97b7beb5ffb0391ae0f9a765e3cfe25dec761674480e71f91192',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',12),
(N'EVT-000012-2',N'99b803b90e17502e3e2225944bf68030d6df24d68657dbf3ca7532994633f46f',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',16),
(N'EVT-000012-4',N'b586b1845cca2dca43e4a4c3e89eb1d915f2c3fc401bd97be4a368ed463d4fb9',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',18),
(N'EVT-000013-1',N'b77bb432c4f356de8bf03887ce5d1d43d5011988d7ed410319dc2691de3f1229',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',13),
(N'EVT-000013-2',N'288b320c245d02aec889dac9c2f8437415a4da4fdb28c6d88c6cb9bfba69961c',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',10),
(N'EVT-000013-4',N'45b02175745efbc0a1507eb72f27bb1a4c2f5c010d9444091342fc717063af55',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',8),
(N'EVT-000014-1',N'701abdf2af4e6a7aab92070d56edc1a7ff79fdb036cc82e21b85de1ba36a345a',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',16),
(N'EVT-000014-2',N'b53e32cc1509dd50bbfc3b86efadba8acd0c1fe5ac98f57a05d96815eda5b978',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',5),
(N'EVT-000014-4',N'f1c8f787178b95af572bc0af90cf500701d0e13fc7aae54af5714e9438e8aa6e',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',9),
(N'EVT-000015-1',N'232d2e6014148b7a33661614e290f3119c913ce40888b418d382ce77d72eb17f',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',11),
(N'EVT-000015-2',N'c0c5b5270b24957728288bcd8f857ef58f2c222b6f1dc8bd6fa9c6ca45c803fb',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',11),
(N'EVT-000015-4',N'f1b823db70b1e3afb205b745ed165e6f773d4eb6143ef4bfa790150875f67357',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',6),
(N'EVT-000016-1',N'fc298fc595e39481a037d930117d06ba6a22fba389d25e5895d26b7e35e76103',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',20),
(N'EVT-000016-2',N'36f4beea5ab627be69ad72318fed8ff80db4e6396df77fe152d320cbb2ea7f6c',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',9),
(N'EVT-000016-4',N'423b2818cd059823dab12047fc45831f0407070b81bd6543aacdce2b7818f2bb',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',1),
(N'EVT-000017-1',N'f441f250838c095cd1ef3bbad3f8122324e0e966eb80c9e80e8ed4d45bbf7f50',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',14),
(N'EVT-000017-2',N'61f14df652e561f6e56143e18abb72593156d359ceaa7f91d320a5b36bb984e8',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',13),
(N'EVT-000017-3',N'766d221be972bbd15a798729778c91814de7dcff4134d95f7a1d88e29ce97004',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',1),
(N'EVT-000017-4',N'7fb6b909a1b01c21c9d32f16d283a73b51901422431425e2395e87f1c5b490ce',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',10),
(N'EVT-000018-1',N'bfe0763df6ba61585ec2c63fbae911c9542a5730241d000546e3c8cb7e42f90c',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',19),
(N'EVT-000019-1',N'6b35ab1b58e4f713d87b07b10d2f667dc3510a15ef2cc69ac723426666d7b352',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',8),
(N'EVT-000019-2',N'45c5b5583e155116adc3f0789ad52bf967b967aea280edc4a5e16abc5332b1e1',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',2),
(N'EVT-000019-4',N'3f0ac6ad73540c53f438961c902ecc68efdb3f437492e341e9948b2fd93e8e95',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',14),
(N'EVT-000020-1',N'd7c6d786b9992171ce8042c577d2d62e253033a2ea4096b75078355eef43e30f',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',5);


IF EXISTS(SELECT * FROM @expected_registry EXCEPT SELECT r.event_id,r.payload_hash,m.sha256,b.line_number FROM silver.event_registry r JOIN bronze.delivery b ON r.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id) OR EXISTS(SELECT r.event_id,r.payload_hash,m.sha256,b.line_number FROM silver.event_registry r JOIN bronze.delivery b ON r.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id EXCEPT SELECT * FROM @expected_registry)
 THROW 51206,'Cloud event registry differs from SQLite reference',1;


DECLARE @expected_silver TABLE(line_id varchar(80) COLLATE Latin1_General_100_BIN2,source_version int,event_id varchar(80) COLLATE Latin1_General_100_BIN2,payload_hash char(64),source_sha char(64),line_number int);
INSERT @expected_silver VALUES
(N'LIN-000001',1,N'EVT-000001-1',N'a8a815b731fb8982f14394706fa18f6f7dadef239ae184d1bf08d92c08e4b454',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',4),
(N'LIN-000002',1,N'EVT-000002-1',N'd43f597988327d962b1373f5419fe84f76d80c8584f9b19ec5d4b19ef56405d1',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',1),
(N'LIN-000002',2,N'EVT-000002-2',N'8dd745be60659179e00193660bf893059dcf2ca7ab0ca85e32ea60b2f2a2909b',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',15),
(N'LIN-000002',3,N'EVT-000002-3',N'a32b0a7596dfda61bf6576730e66748b6362dc567aa4048d157251ea86bbd7c6',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',3),
(N'LIN-000003',1,N'EVT-000003-1',N'536bb404b14a37ce96d5940d1c0b6f79d6c76a84e2dd10efa143abc5c43af4a6',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',2),
(N'LIN-000003',2,N'EVT-000003-2',N'2a9c7073a578469798360edc7d7f09481e110a0a32eb450ea2f71c45ebc69b0b',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',8),
(N'LIN-000003',4,N'EVT-000003-4',N'c2cd212e76675a7a7338949cc4c8761e3125f447299dfcdff99f78c2e7ff7315',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',4),
(N'LIN-000004',1,N'EVT-000004-1',N'0d24751c7d1f774d834dbe80411c8358f6316b3dd9988a7092aab6d3c69befef',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',15),
(N'LIN-000004',2,N'EVT-000004-2',N'fb96a32b646076ebe0934e1c87c2f6cf2fff7aeb985d4342c8732371523300a7',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',17),
(N'LIN-000004',4,N'EVT-000004-4',N'a115df7252bad645299590c639bf8d2e82fbfe7983abd180376f5f28d3f08d65',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',17),
(N'LIN-000005',1,N'EVT-000005-1',N'78febeeb779a980a65f28c02e2f229cee2e9ca6e17a60d89d534893f18f94e68',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',10),
(N'LIN-000005',2,N'EVT-000005-2',N'18d0ab573ac0de2f2d2cb5f2eb50792f0a0eb4fedf6bc331b401a1f06927877d',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',12),
(N'LIN-000005',4,N'EVT-000005-4',N'301c94a8cd65295e008ec31c605591a611d3751d1294d5409a4060725b1555ea',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',12),
(N'LIN-000006',1,N'EVT-000006-1',N'bd2ffc7d443808741288f34fcf2764edd5a715ed39cb60729ba7a2b1f3d974f7',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',18),
(N'LIN-000006',2,N'EVT-000006-2',N'c5531aba78e4a4a2acbdad782763e57a4cfc8bf4756969187d49ffa1e78e70df',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',3),
(N'LIN-000007',1,N'EVT-000007-1',N'b5d130ab4f0ab626f16c554daabcac851b23b53f9209918b805086998a6c2cfb',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',9),
(N'LIN-000007',2,N'EVT-000007-2',N'0f08ae7673932bc3760ac05926c72f1ecd505dc008aea3d4c16e3c8550430598',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',7),
(N'LIN-000007',4,N'EVT-000007-4',N'8ed80713a1b31115f5707ed13c3984ba7695bf282f886491e6e4816e49923e05',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',15),
(N'LIN-000008',1,N'EVT-000008-1',N'2e2ed57519179f458d196175f05956c307c4b3da2c3bf4f95905b390fe2e49b9',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',3),
(N'LIN-000008',2,N'EVT-000008-2',N'c0a04ba0fb882935f9d09d3ef47f40b197066007e04c724dc0c46b1becab48d5',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',6),
(N'LIN-000008',4,N'EVT-000008-4',N'4d8e0f6afe7e65c718809d0fac4e700f536ca7aec92df98f172a6165a8c6dab4',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',5),
(N'LIN-000009',1,N'EVT-000009-1',N'8ea22eeb420500ce622ddeb0d29c9d9e6d583d52ec55e0462596dbce6d73aa24',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',17),
(N'LIN-000009',2,N'EVT-000009-2',N'c5e8100729609a7c2d83fade7b222883c22ebe5abdf813d56c29cd33c35b89fb',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',4),
(N'LIN-000009',3,N'EVT-000009-3',N'b1078e8402f769ad087ad4677bd4b63a40ceab57a15eb0ddeccf14266be054da',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',7),
(N'LIN-000010',1,N'EVT-000010-1',N'bd80db228b414cb3cc421eab7ad367c62f36615cd8200b3b2e7cd2ccf0827f66',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',6),
(N'LIN-000010',2,N'EVT-000010-2',N'b75203023427b292aace78ffebccdf08aa5cfb1025a3a80f9aeeb7037b30d375',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',13),
(N'LIN-000010',4,N'EVT-000010-4',N'9175e446606dc71969a0d0f095bd89e8c26dfca188aec8707e93c8eb3e8994fe',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',16),
(N'LIN-000011',1,N'EVT-000011-1',N'4edd08171a4312a77a5b38a8d344b21743251300fbffe8f13d48f409567cd65b',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',7),
(N'LIN-000011',2,N'EVT-000011-2',N'b90897d77037a97b2f22919e54910596ce1bb667803840e75fb0f2c822dadf9d',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',14),
(N'LIN-000011',3,N'EVT-000011-3',N'c7633649699559115738353b43dc6af95531b110914ca899b44d9f2054472f83',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',11),
(N'LIN-000012',1,N'EVT-000012-1',N'4f1e9e55ba2ed3601d8b385efb112ad51b9e04087acac9b92a8ff2d7c6b99ec0',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',12),
(N'LIN-000012',2,N'EVT-000012-2',N'af1ec62a730471c6094ff2b78f09006ebdc21b2d5f256a3c7a19955905cb9252',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',16),
(N'LIN-000012',4,N'EVT-000012-4',N'73411c4aaf7baf364c0a56083cdd7e443df0ae374eea17b6b0db14729edae35a',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',18),
(N'LIN-000013',1,N'EVT-000013-1',N'd6a149d2a61cc0b2be09472488a793262f4bb7f78e53ff23be634531b1a91ec0',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',13),
(N'LIN-000013',2,N'EVT-000013-2',N'c08389d0b19763a41c4b027a84ca55c989f9abf724f8a11a53de984a8fbb4150',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',10),
(N'LIN-000013',4,N'EVT-000013-4',N'd7af95eff8b82b3941b488aea825eac87415945e8bca555d083797aa38670aa8',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',8),
(N'LIN-000014',1,N'EVT-000014-1',N'a6c14fd0bb60588f17e68b638feb5bcc79adbbec511dda5566fa524d1d3a1b27',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',16),
(N'LIN-000014',2,N'EVT-000014-2',N'5938f0630e344b63a14fa7833cfd83add46a206bd4d5bf649f19bfb9e4235856',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',5),
(N'LIN-000014',4,N'EVT-000014-4',N'c4fd57ef9ef32170091a4410978e139e7944de39f1f783b9fe1ee77d43588931',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',9),
(N'LIN-000015',1,N'EVT-000015-1',N'7f27d749765705efef5beb2594450a95c8a6f188d711ba4a2bfcadacbf870fa1',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',11),
(N'LIN-000015',2,N'EVT-000015-2',N'73ea8883f4828419d98615d4ee44e21d4b94dc04aaf06dec7c3e9f8043218ffb',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',11),
(N'LIN-000015',4,N'EVT-000015-4',N'2ea4582cf2bf339df0543ed622a6c6a646fb7e0a5c930a1cb9d96498d91aa7c6',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',6),
(N'LIN-000016',1,N'EVT-000016-1',N'c695b30217a57439fdae6a6bb40ad4954913af07d4b6769f65d7cb3b4d83281d',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',20),
(N'LIN-000016',2,N'EVT-000016-2',N'034def50a0e4cac7defb4358502c2f65a7a28f92738f7ebe9857e65fbacc4c96',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',9),
(N'LIN-000016',4,N'EVT-000016-4',N'2e9801f589469db17b264910f2e261df5db755cab35561a112fa38956a939f3a',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',1),
(N'LIN-000017',1,N'EVT-000017-1',N'19cc6bb7e2a636bc6686ece151153819dcbe77aeca0ae768713765aa2346f478',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',14),
(N'LIN-000017',2,N'EVT-000017-2',N'714bd0c4610e643070ae8b80ec71376ab9b65a6507cf73b27b0c0943648663b3',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',13),
(N'LIN-000017',3,N'EVT-000017-3',N'2ed0e6fbb05bc10d680482b4afa0544dffb21805699068840c13a12a26bbce20',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',1),
(N'LIN-000017',4,N'EVT-000017-4',N'725eb01df45d2f8da3d0bc4e853ef48f8b2fc6a7a94104a5150555f2d021fbfe',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',10),
(N'LIN-000018',1,N'EVT-000018-1',N'8bcde3e827d67fd14989b97dd6e29ab150ad8f56062afe62d369b5db22421b7e',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',19),
(N'LIN-000019',1,N'EVT-000019-1',N'012af90bdfa0c8db5cda2ed225ebae2a3951e89b33f19f0060fa1e6ff2346d64',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',8),
(N'LIN-000019',2,N'EVT-000019-2',N'0259e4b88c97a6ef48f3e6309028e839bf60dc4bfbcfcf125feae05b8a8b329d',N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',2),
(N'LIN-000019',4,N'EVT-000019-4',N'd6e083e5ec02e2f10086eb27f35e5fa30e3a5d612dc9befc258734e80648d489',N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',14),
(N'LIN-000020',1,N'EVT-000020-1',N'08d7e729c0c3ae28f23878820a9c566b39bf7ac3920e63a0bf734d91bdcc8a3f',N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',5);


IF EXISTS(SELECT * FROM @expected_silver EXCEPT SELECT v.line_id,v.source_version,v.event_id,v.payload_hash,m.sha256,b.line_number FROM silver.version_history v JOIN bronze.delivery b ON v.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id) OR EXISTS(SELECT v.line_id,v.source_version,v.event_id,v.payload_hash,m.sha256,b.line_number FROM silver.version_history v JOIN bronze.delivery b ON v.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id EXCEPT SELECT * FROM @expected_silver)
 THROW 51207,'Cloud Silver hashes/lineage differ from SQLite reference',1;


DECLARE @expected_quarantine TABLE(source_sha char(64),line_number int,reasons_json nvarchar(max));
INSERT @expected_quarantine VALUES
(N'6516c3d346a621eb15cc0b8dab26fde3690e92de4c08cdbb1b6d35519640dfe5',1,N'["invalid_json"]'),
(N'6516c3d346a621eb15cc0b8dab26fde3690e92de4c08cdbb1b6d35519640dfe5',2,N'["missing:channel","missing:customer_id","missing:discount_cents","missing:event_time","missing:line_id","missing:order_created_at","missing:order_id","missing:product_id","missing:quantity","missing:region","missing:source_version","missing:status","missing:unit_price_cents"]');


IF EXISTS(SELECT * FROM @expected_quarantine EXCEPT SELECT m.sha256,b.line_number,q.reasons_json FROM bronze.quarantine q JOIN bronze.delivery b ON q.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id) OR EXISTS(SELECT m.sha256,b.line_number,q.reasons_json FROM bronze.quarantine q JOIN bronze.delivery b ON q.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id EXCEPT SELECT * FROM @expected_quarantine)
 THROW 51208,'Cloud quarantine reasons differ from SQLite reference',1;


DECLARE @expected_batches TABLE(sha256 char(64),byte_count bigint,row_count int);
INSERT @expected_batches VALUES
(N'2dc5f1079218d9503f77b630ceea80e1cb7fac209bafc68862824d03cbbdaa99',6989,20),
(N'4b222c82882f035f2cf4300d0e9e811a80b0dfe4337c7decc108ce13892a5096',5915,17),
(N'54e58251594a92ab9b95757732a0b8329ecd512fecbc530222a8da6a9194b0f8',6331,18),
(N'6516c3d346a621eb15cc0b8dab26fde3690e92de4c08cdbb1b6d35519640dfe5',54,2);


IF EXISTS(SELECT e.sha256,e.byte_count,e.row_count FROM @expected_batches e
 EXCEPT SELECT m.sha256,m.[bytes],COUNT(b.bronze_id) FROM obs.batch_manifest m LEFT JOIN bronze.delivery b ON b.batch_id=m.batch_id GROUP BY m.sha256,m.[bytes])
 OR EXISTS(SELECT m.sha256,m.[bytes],COUNT(b.bronze_id) FROM obs.batch_manifest m LEFT JOIN bronze.delivery b ON b.batch_id=m.batch_id GROUP BY m.sha256,m.[bytes]
 EXCEPT SELECT e.sha256,e.byte_count,e.row_count FROM @expected_batches e)
 THROW 51209,'Cloud raw manifest row/byte counts differ from fixture',1;
DECLARE @batch bigint,@sha char(64),@n int,@bytes bigint,@i int,@raw varbinary(max),@acc varbinary(max);
DECLARE manifest_cursor CURSOR LOCAL FAST_FORWARD FOR
 SELECT m.batch_id,m.sha256,e.row_count,e.byte_count FROM obs.batch_manifest m JOIN @expected_batches e ON m.sha256=e.sha256;
OPEN manifest_cursor;
FETCH NEXT FROM manifest_cursor INTO @batch,@sha,@n,@bytes;
WHILE @@FETCH_STATUS=0
BEGIN
 SET @acc=0x; SET @i=1;
 WHILE @i<=@n BEGIN
   SET @raw=NULL;
   SELECT @raw=raw_bytes FROM bronze.delivery WHERE batch_id=@batch AND line_number=@i;
   IF @raw IS NULL THROW 51210,'Cloud raw source line missing',1;
   SET @acc=@acc+@raw; SET @i+=1;
 END;
 IF DATALENGTH(@acc)<>@bytes OR LOWER(CONVERT(varchar(64),HASHBYTES('SHA2_256',@acc),2))<>@sha
   THROW 51211,'Cloud original file bytes do not reconstruct to fixture hash',1;
 FETCH NEXT FROM manifest_cursor INTO @batch,@sha,@n,@bytes;
END;
CLOSE manifest_cursor; DEALLOCATE manifest_cursor;

SELECT 'PASS: Azure and SQLite fixture reconcile' AS verification_status, DB_NAME() AS connected_database,
(SELECT bronze_deliveries FROM @expected_counts) AS bronze_deliveries,
(SELECT silver_versions FROM @expected_counts) AS silver_versions,
(SELECT quarantined FROM @expected_counts) AS quarantined,
(SELECT current_lines FROM @expected_counts) AS current_lines,
(SELECT mart_groups FROM @expected_counts) AS mart_groups,
(SELECT committed_batches FROM @expected_counts) AS committed_batches,
(SELECT duplicates FROM @expected_counts) AS duplicates,
(SELECT stale FROM @expected_counts) AS stale,
(SELECT distinct_orders FROM @expected_totals) AS distinct_orders,
(SELECT booked_revenue_cents FROM @expected_totals) AS booked_revenue_cents,
(SELECT delivered_lines FROM @expected_totals) AS delivered_lines,
(SELECT cancelled_lines FROM @expected_totals) AS cancelled_lines,
(SELECT COUNT(*) FROM obs.pipeline_run WHERE status='skipped') AS exact_replays_skipped,
(SELECT COUNT(*) FROM @issues) AS reconciliation_issues;

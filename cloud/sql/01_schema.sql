-- Run ONLY inside a verified eligible Azure SQL Database (not master).
-- Idempotent object creation; no database/server provisioning or DROP statements.
SET NOCOUNT ON;
SET XACT_ABORT ON;
IF DB_NAME() IN ('master','tempdb','model','msdb') THROW 51000,'Refusing a system database',1;
IF SCHEMA_ID('obs') IS NULL EXEC('CREATE SCHEMA obs');
IF SCHEMA_ID('bronze') IS NULL EXEC('CREATE SCHEMA bronze');
IF SCHEMA_ID('silver') IS NULL EXEC('CREATE SCHEMA silver');
IF SCHEMA_ID('gold') IS NULL EXEC('CREATE SCHEMA gold');
GO
IF OBJECT_ID('obs.pipeline_run','U') IS NULL CREATE TABLE obs.pipeline_run(
 run_id bigint IDENTITY PRIMARY KEY,batch_name nvarchar(260) NOT NULL,sha256 char(64) NOT NULL,
 started_at datetime2(3) NOT NULL,finished_at datetime2(3) NOT NULL,
 status varchar(10) NOT NULL CHECK(status IN ('ok','warning','skipped','failed')),
 read_rows int NOT NULL DEFAULT 0,inserted_versions int NOT NULL DEFAULT 0,
 updated_lines int NOT NULL DEFAULT 0,exact_duplicates int NOT NULL DEFAULT 0,
 semantic_duplicates int NOT NULL DEFAULT 0,stale_versions int NOT NULL DEFAULT 0,
 late_arrivals int NOT NULL DEFAULT 0,quarantined int NOT NULL DEFAULT 0,
 mart_groups_rebuilt int NOT NULL DEFAULT 0,max_event_time char(20) NULL,
 duration_ms int NOT NULL DEFAULT 0,note nvarchar(300) NULL
);
IF OBJECT_ID('obs.batch_manifest','U') IS NULL CREATE TABLE obs.batch_manifest(
 batch_id bigint IDENTITY PRIMARY KEY,sha256 char(64) NOT NULL UNIQUE,batch_name nvarchar(260) NOT NULL,
 [bytes] bigint NOT NULL,processed_at datetime2(3) NOT NULL,run_id bigint NOT NULL REFERENCES obs.pipeline_run(run_id)
);
IF OBJECT_ID('bronze.delivery','U') IS NULL CREATE TABLE bronze.delivery(
 bronze_id bigint IDENTITY PRIMARY KEY,batch_id bigint NOT NULL REFERENCES obs.batch_manifest(batch_id),
 line_number int NOT NULL,raw_bytes varbinary(max) NOT NULL,event_id varchar(80) NULL,
 disposition varchar(15) NOT NULL CHECK(disposition IN ('applied','stale','duplicate','quarantined')),
 UNIQUE(batch_id,line_number)
);
IF OBJECT_ID('bronze.quarantine','U') IS NULL CREATE TABLE bronze.quarantine(
 bronze_id bigint PRIMARY KEY REFERENCES bronze.delivery(bronze_id),
 reasons_json nvarchar(max) NOT NULL CHECK(ISJSON(reasons_json)=1),detected_at datetime2(3) NOT NULL
);
IF OBJECT_ID('silver.event_registry','U') IS NULL CREATE TABLE silver.event_registry(
 event_id varchar(80) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,payload_hash char(64) NOT NULL,
 bronze_id bigint NOT NULL REFERENCES bronze.delivery(bronze_id)
);
IF OBJECT_ID('silver.version_history','U') IS NULL CREATE TABLE silver.version_history(
 line_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL,source_version int NOT NULL CHECK(source_version>0),
 payload_hash char(64) NOT NULL,event_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL UNIQUE,
 bronze_id bigint NOT NULL REFERENCES bronze.delivery(bronze_id),
 order_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL,customer_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL,product_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL,
 event_time char(20) NOT NULL,order_created_at char(20) NOT NULL,
 channel varchar(15) NOT NULL,region varchar(2) NOT NULL,status varchar(12) NOT NULL,
 quantity int NOT NULL CHECK(quantity>0),unit_price_cents bigint NOT NULL CHECK(unit_price_cents>0),
 discount_cents bigint NOT NULL,
 CONSTRAINT CK_version_history_discount CHECK(discount_cents>=0 AND discount_cents<=quantity*unit_price_cents),
 PRIMARY KEY(line_id,source_version)
);
IF OBJECT_ID('silver.current_version','U') IS NULL CREATE TABLE silver.current_version(
 line_id varchar(80) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,source_version int NOT NULL,
 FOREIGN KEY(line_id,source_version) REFERENCES silver.version_history(line_id,source_version)
);
IF OBJECT_ID('gold.dim_product','U') IS NULL CREATE TABLE gold.dim_product(
 product_id varchar(80) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,category varchar(20) NOT NULL
);
IF OBJECT_ID('gold.dim_channel','U') IS NULL CREATE TABLE gold.dim_channel(channel varchar(15) PRIMARY KEY);
IF OBJECT_ID('gold.dim_region','U') IS NULL CREATE TABLE gold.dim_region(region varchar(2) PRIMARY KEY,region_name varchar(30) NOT NULL);
IF OBJECT_ID('gold.dim_date','U') IS NULL CREATE TABLE gold.dim_date(date_key char(10) PRIMARY KEY);
IF OBJECT_ID('gold.fact_order_line','U') IS NULL CREATE TABLE gold.fact_order_line(
 line_id varchar(80) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,source_version int NOT NULL,
 order_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL,customer_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL,
 product_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL REFERENCES gold.dim_product(product_id),
 date_key char(10) NOT NULL REFERENCES gold.dim_date(date_key),channel varchar(15) NOT NULL REFERENCES gold.dim_channel(channel),
 region varchar(2) NOT NULL REFERENCES gold.dim_region(region),status varchar(12) NOT NULL,quantity int NOT NULL,
 gross_cents bigint NOT NULL,discount_cents bigint NOT NULL,booked_revenue_cents bigint NOT NULL,
 FOREIGN KEY(line_id,source_version) REFERENCES silver.version_history(line_id,source_version)
);
IF NOT EXISTS(SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('gold.fact_order_line') AND name='IX_fact_group')
 CREATE INDEX IX_fact_group ON gold.fact_order_line(date_key,channel,region);
IF OBJECT_ID('gold.mart_daily_channel_region','U') IS NULL CREATE TABLE gold.mart_daily_channel_region(
 date_key char(10) NOT NULL REFERENCES gold.dim_date(date_key),channel varchar(15) NOT NULL REFERENCES gold.dim_channel(channel),
 region varchar(2) NOT NULL REFERENCES gold.dim_region(region),line_count bigint NOT NULL,
 distinct_orders bigint NOT NULL,booked_lines bigint NOT NULL,fulfilled_lines bigint NOT NULL,cancelled_lines bigint NOT NULL,
 booked_units bigint NOT NULL,booked_revenue_cents bigint NOT NULL,PRIMARY KEY(date_key,channel,region)
);
GO
CREATE OR ALTER VIEW silver.v_current AS
 SELECT v.* FROM silver.current_version c JOIN silver.version_history v
 ON c.line_id=v.line_id AND c.source_version=v.source_version;
GO
CREATE OR ALTER VIEW gold.v_expected_fact AS
 SELECT line_id,source_version,order_id,customer_id,product_id,LEFT(order_created_at,10) date_key,
 channel,region,status,quantity,quantity*unit_price_cents gross_cents,discount_cents,
 CASE WHEN status IN ('paid','shipped','delivered') THEN quantity*unit_price_cents-discount_cents ELSE 0 END booked_revenue_cents
 FROM silver.v_current;
GO
CREATE OR ALTER VIEW gold.v_expected_mart AS
 SELECT date_key,channel,region,COUNT_BIG(*) line_count,COUNT_BIG(DISTINCT order_id) distinct_orders,
 SUM(CAST(CASE WHEN status IN ('paid','shipped','delivered') THEN 1 ELSE 0 END AS bigint)) booked_lines,
 SUM(CAST(CASE WHEN status='delivered' THEN 1 ELSE 0 END AS bigint)) fulfilled_lines,
 SUM(CAST(CASE WHEN status='cancelled' THEN 1 ELSE 0 END AS bigint)) cancelled_lines,
 SUM(CAST(CASE WHEN status IN ('paid','shipped','delivered') THEN quantity ELSE 0 END AS bigint)) booked_units,
 SUM(booked_revenue_cents) booked_revenue_cents
 FROM gold.fact_order_line GROUP BY date_key,channel,region;
GO
CREATE OR ALTER VIEW obs.v_lineage AS
 SELECT f.line_id,f.source_version,f.status,f.booked_revenue_cents,v.event_id,b.line_number,m.batch_name,m.sha256
 FROM gold.fact_order_line f JOIN silver.version_history v ON f.line_id=v.line_id AND f.source_version=v.source_version
 JOIN bronze.delivery b ON v.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id;
GO
-- Fixed reference catalog: same deterministic SKU categories as the generator.
IF NOT EXISTS(SELECT 1 FROM gold.dim_channel WHERE channel='app') INSERT gold.dim_channel VALUES('app');
IF NOT EXISTS(SELECT 1 FROM gold.dim_channel WHERE channel='web') INSERT gold.dim_channel VALUES('web');
IF NOT EXISTS(SELECT 1 FROM gold.dim_channel WHERE channel='marketplace') INSERT gold.dim_channel VALUES('marketplace');
INSERT gold.dim_region SELECT r.region,r.region_name FROM (VALUES('SE','Southeast'),('S','South'),('NE','Northeast'),('CO','Central-West'),('N','North')) r(region,region_name)
 WHERE NOT EXISTS(SELECT 1 FROM gold.dim_region t WHERE t.region=r.region);
DECLARE @i int=1,@sku varchar(80),@category varchar(20);
WHILE @i<=50 BEGIN
 SET @sku=CONCAT('SKU-',RIGHT(CONCAT('000',@i),3));
 SET @category=CASE (@i-1)%5 WHEN 0 THEN 'electronics' WHEN 1 THEN 'home' WHEN 2 THEN 'sports' WHEN 3 THEN 'fashion' ELSE 'books' END;
 IF NOT EXISTS(SELECT 1 FROM gold.dim_product WHERE product_id=@sku) INSERT gold.dim_product VALUES(@sku,@category);
 SET @i+=1;
END;
GO

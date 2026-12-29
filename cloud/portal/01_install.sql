SET NOCOUNT ON;
SET XACT_ABORT ON;
IF DB_NAME() IN ('master','tempdb','model','msdb') THROW 51000,'Refusing a system database',1;


IF OBJECT_ID('obs.pipeline_run','U') IS NOT NULL EXEC sys.sp_executesql N'IF EXISTS(SELECT 1 FROM obs.pipeline_run) THROW 51101,''Database already has Eventline run history; do not reset it'',1;';

IF OBJECT_ID('obs.batch_manifest','U') IS NOT NULL EXEC sys.sp_executesql N'IF EXISTS(SELECT 1 FROM obs.batch_manifest) THROW 51102,''Database already contains Eventline data'',1;';

IF OBJECT_ID('bronze.delivery','U') IS NOT NULL EXEC sys.sp_executesql N'IF EXISTS(SELECT 1 FROM bronze.delivery) THROW 51102,''Database already contains Eventline data'',1;';

IF OBJECT_ID('bronze.quarantine','U') IS NOT NULL EXEC sys.sp_executesql N'IF EXISTS(SELECT 1 FROM bronze.quarantine) THROW 51102,''Database already contains Eventline data'',1;';

IF OBJECT_ID('silver.event_registry','U') IS NOT NULL EXEC sys.sp_executesql N'IF EXISTS(SELECT 1 FROM silver.event_registry) THROW 51102,''Database already contains Eventline data'',1;';

IF OBJECT_ID('silver.version_history','U') IS NOT NULL EXEC sys.sp_executesql N'IF EXISTS(SELECT 1 FROM silver.version_history) THROW 51102,''Database already contains Eventline data'',1;';

IF OBJECT_ID('silver.current_version','U') IS NOT NULL EXEC sys.sp_executesql N'IF EXISTS(SELECT 1 FROM silver.current_version) THROW 51102,''Database already contains Eventline data'',1;';

IF OBJECT_ID('gold.fact_order_line','U') IS NOT NULL EXEC sys.sp_executesql N'IF EXISTS(SELECT 1 FROM gold.fact_order_line) THROW 51102,''Database already contains Eventline data'',1;';

IF OBJECT_ID('gold.mart_daily_channel_region','U') IS NOT NULL EXEC sys.sp_executesql N'IF EXISTS(SELECT 1 FROM gold.mart_daily_channel_region) THROW 51102,''Database already contains Eventline data'',1;';

BEGIN TRY

EXEC sys.sp_executesql N'-- Run ONLY inside a verified eligible Azure SQL Database (not master).
-- Idempotent object creation; no database/server provisioning or DROP statements.
SET NOCOUNT ON;
SET XACT_ABORT ON;
IF DB_NAME() IN (''master'',''tempdb'',''model'',''msdb'') THROW 51000,''Refusing a system database'',1;
IF SCHEMA_ID(''obs'') IS NULL EXEC(''CREATE SCHEMA obs'');
IF SCHEMA_ID(''bronze'') IS NULL EXEC(''CREATE SCHEMA bronze'');
IF SCHEMA_ID(''silver'') IS NULL EXEC(''CREATE SCHEMA silver'');
IF SCHEMA_ID(''gold'') IS NULL EXEC(''CREATE SCHEMA gold'');';

EXEC sys.sp_executesql N'IF OBJECT_ID(''obs.pipeline_run'',''U'') IS NULL CREATE TABLE obs.pipeline_run(
 run_id bigint IDENTITY PRIMARY KEY,batch_name nvarchar(260) NOT NULL,sha256 char(64) NOT NULL,
 started_at datetime2(3) NOT NULL,finished_at datetime2(3) NOT NULL,
 status varchar(10) NOT NULL CHECK(status IN (''ok'',''warning'',''skipped'',''failed'')),
 read_rows int NOT NULL DEFAULT 0,inserted_versions int NOT NULL DEFAULT 0,
 updated_lines int NOT NULL DEFAULT 0,exact_duplicates int NOT NULL DEFAULT 0,
 semantic_duplicates int NOT NULL DEFAULT 0,stale_versions int NOT NULL DEFAULT 0,
 late_arrivals int NOT NULL DEFAULT 0,quarantined int NOT NULL DEFAULT 0,
 mart_groups_rebuilt int NOT NULL DEFAULT 0,max_event_time char(20) NULL,
 duration_ms int NOT NULL DEFAULT 0,note nvarchar(300) NULL
);
IF OBJECT_ID(''obs.batch_manifest'',''U'') IS NULL CREATE TABLE obs.batch_manifest(
 batch_id bigint IDENTITY PRIMARY KEY,sha256 char(64) NOT NULL UNIQUE,batch_name nvarchar(260) NOT NULL,
 [bytes] bigint NOT NULL,processed_at datetime2(3) NOT NULL,run_id bigint NOT NULL REFERENCES obs.pipeline_run(run_id)
);
IF OBJECT_ID(''bronze.delivery'',''U'') IS NULL CREATE TABLE bronze.delivery(
 bronze_id bigint IDENTITY PRIMARY KEY,batch_id bigint NOT NULL REFERENCES obs.batch_manifest(batch_id),
 line_number int NOT NULL,raw_bytes varbinary(max) NOT NULL,event_id varchar(80) NULL,
 disposition varchar(15) NOT NULL CHECK(disposition IN (''applied'',''stale'',''duplicate'',''quarantined'')),
 UNIQUE(batch_id,line_number)
);
IF OBJECT_ID(''bronze.quarantine'',''U'') IS NULL CREATE TABLE bronze.quarantine(
 bronze_id bigint PRIMARY KEY REFERENCES bronze.delivery(bronze_id),
 reasons_json nvarchar(max) NOT NULL CHECK(ISJSON(reasons_json)=1),detected_at datetime2(3) NOT NULL
);
IF OBJECT_ID(''silver.event_registry'',''U'') IS NULL CREATE TABLE silver.event_registry(
 event_id varchar(80) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,payload_hash char(64) NOT NULL,
 bronze_id bigint NOT NULL REFERENCES bronze.delivery(bronze_id)
);
IF OBJECT_ID(''silver.version_history'',''U'') IS NULL CREATE TABLE silver.version_history(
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
IF OBJECT_ID(''silver.current_version'',''U'') IS NULL CREATE TABLE silver.current_version(
 line_id varchar(80) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,source_version int NOT NULL,
 FOREIGN KEY(line_id,source_version) REFERENCES silver.version_history(line_id,source_version)
);
IF OBJECT_ID(''gold.dim_product'',''U'') IS NULL CREATE TABLE gold.dim_product(
 product_id varchar(80) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,category varchar(20) NOT NULL
);
IF OBJECT_ID(''gold.dim_channel'',''U'') IS NULL CREATE TABLE gold.dim_channel(channel varchar(15) PRIMARY KEY);
IF OBJECT_ID(''gold.dim_region'',''U'') IS NULL CREATE TABLE gold.dim_region(region varchar(2) PRIMARY KEY,region_name varchar(30) NOT NULL);
IF OBJECT_ID(''gold.dim_date'',''U'') IS NULL CREATE TABLE gold.dim_date(date_key char(10) PRIMARY KEY);
IF OBJECT_ID(''gold.fact_order_line'',''U'') IS NULL CREATE TABLE gold.fact_order_line(
 line_id varchar(80) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,source_version int NOT NULL,
 order_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL,customer_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL,
 product_id varchar(80) COLLATE Latin1_General_100_BIN2 NOT NULL REFERENCES gold.dim_product(product_id),
 date_key char(10) NOT NULL REFERENCES gold.dim_date(date_key),channel varchar(15) NOT NULL REFERENCES gold.dim_channel(channel),
 region varchar(2) NOT NULL REFERENCES gold.dim_region(region),status varchar(12) NOT NULL,quantity int NOT NULL,
 gross_cents bigint NOT NULL,discount_cents bigint NOT NULL,booked_revenue_cents bigint NOT NULL,
 FOREIGN KEY(line_id,source_version) REFERENCES silver.version_history(line_id,source_version)
);
IF NOT EXISTS(SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID(''gold.fact_order_line'') AND name=''IX_fact_group'')
 CREATE INDEX IX_fact_group ON gold.fact_order_line(date_key,channel,region);
IF OBJECT_ID(''gold.mart_daily_channel_region'',''U'') IS NULL CREATE TABLE gold.mart_daily_channel_region(
 date_key char(10) NOT NULL REFERENCES gold.dim_date(date_key),channel varchar(15) NOT NULL REFERENCES gold.dim_channel(channel),
 region varchar(2) NOT NULL REFERENCES gold.dim_region(region),line_count bigint NOT NULL,
 distinct_orders bigint NOT NULL,booked_lines bigint NOT NULL,fulfilled_lines bigint NOT NULL,cancelled_lines bigint NOT NULL,
 booked_units bigint NOT NULL,booked_revenue_cents bigint NOT NULL,PRIMARY KEY(date_key,channel,region)
);';

EXEC sys.sp_executesql N'CREATE OR ALTER VIEW silver.v_current AS
 SELECT v.* FROM silver.current_version c JOIN silver.version_history v
 ON c.line_id=v.line_id AND c.source_version=v.source_version;';

EXEC sys.sp_executesql N'CREATE OR ALTER VIEW gold.v_expected_fact AS
 SELECT line_id,source_version,order_id,customer_id,product_id,LEFT(order_created_at,10) date_key,
 channel,region,status,quantity,quantity*unit_price_cents gross_cents,discount_cents,
 CASE WHEN status IN (''paid'',''shipped'',''delivered'') THEN quantity*unit_price_cents-discount_cents ELSE 0 END booked_revenue_cents
 FROM silver.v_current;';

EXEC sys.sp_executesql N'CREATE OR ALTER VIEW gold.v_expected_mart AS
 SELECT date_key,channel,region,COUNT_BIG(*) line_count,COUNT_BIG(DISTINCT order_id) distinct_orders,
 SUM(CAST(CASE WHEN status IN (''paid'',''shipped'',''delivered'') THEN 1 ELSE 0 END AS bigint)) booked_lines,
 SUM(CAST(CASE WHEN status=''delivered'' THEN 1 ELSE 0 END AS bigint)) fulfilled_lines,
 SUM(CAST(CASE WHEN status=''cancelled'' THEN 1 ELSE 0 END AS bigint)) cancelled_lines,
 SUM(CAST(CASE WHEN status IN (''paid'',''shipped'',''delivered'') THEN quantity ELSE 0 END AS bigint)) booked_units,
 SUM(booked_revenue_cents) booked_revenue_cents
 FROM gold.fact_order_line GROUP BY date_key,channel,region;';

EXEC sys.sp_executesql N'CREATE OR ALTER VIEW obs.v_lineage AS
 SELECT f.line_id,f.source_version,f.status,f.booked_revenue_cents,v.event_id,b.line_number,m.batch_name,m.sha256
 FROM gold.fact_order_line f JOIN silver.version_history v ON f.line_id=v.line_id AND f.source_version=v.source_version
 JOIN bronze.delivery b ON v.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id;';

EXEC sys.sp_executesql N'-- Fixed reference catalog: same deterministic SKU categories as the generator.
IF NOT EXISTS(SELECT 1 FROM gold.dim_channel WHERE channel=''app'') INSERT gold.dim_channel VALUES(''app'');
IF NOT EXISTS(SELECT 1 FROM gold.dim_channel WHERE channel=''web'') INSERT gold.dim_channel VALUES(''web'');
IF NOT EXISTS(SELECT 1 FROM gold.dim_channel WHERE channel=''marketplace'') INSERT gold.dim_channel VALUES(''marketplace'');
INSERT gold.dim_region SELECT r.region,r.region_name FROM (VALUES(''SE'',''Southeast''),(''S'',''South''),(''NE'',''Northeast''),(''CO'',''Central-West''),(''N'',''North'')) r(region,region_name)
 WHERE NOT EXISTS(SELECT 1 FROM gold.dim_region t WHERE t.region=r.region);
DECLARE @i int=1,@sku varchar(80),@category varchar(20);
WHILE @i<=50 BEGIN
 SET @sku=CONCAT(''SKU-'',RIGHT(CONCAT(''000'',@i),3));
 SET @category=CASE (@i-1)%5 WHEN 0 THEN ''electronics'' WHEN 1 THEN ''home'' WHEN 2 THEN ''sports'' WHEN 3 THEN ''fashion'' ELSE ''books'' END;
 IF NOT EXISTS(SELECT 1 FROM gold.dim_product WHERE product_id=@sku) INSERT gold.dim_product VALUES(@sku,@category);
 SET @i+=1;
END;';

EXEC sys.sp_executesql N'-- A validated staging temp table #eventline_input is supplied by the same ODBC session.
-- Preserve deterministic first accepted semantics; run once per immutable micro-batch.
CREATE OR ALTER PROCEDURE obs.ingest_batch
 @name nvarchar(260),@sha char(64),@byte_count bigint,@budget decimal(8,7)=0.02
AS
BEGIN
 SET NOCOUNT ON;
 SET XACT_ABORT ON;
 IF OBJECT_ID(''tempdb..#eventline_input'') IS NULL THROW 51001,''Missing validated staging input'',1;
 IF @budget<0 OR @budget>1 THROW 51002,''Invalid quarantine budget'',1;
 DECLARE @started datetime2(3)=SYSUTCDATETIME(),@run bigint,@batch bigint,@lock int,
 @read int=0,@versions int=0,@exact int=0,@semantic int=0,@stale int=0,@late int=0,@q int=0,
 @updated int=0,@groups int=0,@watermark char(20),@max_time char(20),@status varchar(10);
 DECLARE @touched table(line_id varchar(80) COLLATE Latin1_General_100_BIN2 PRIMARY KEY);
 DECLARE @affected table(date_key char(10),channel varchar(15),region varchar(2),PRIMARY KEY(date_key,channel,region));
 BEGIN TRY
  BEGIN TRANSACTION;
  EXEC @lock=sys.sp_getapplock @Resource=''eventline-serial-writer'',@LockMode=''Exclusive'',@LockOwner=''Transaction'',@LockTimeout=10000;
  IF @lock<0 THROW 51003,''Concurrent ingestion lock unavailable'',1;
  IF EXISTS(SELECT 1 FROM obs.batch_manifest WHERE sha256=@sha)
  BEGIN
    INSERT obs.pipeline_run(batch_name,sha256,started_at,finished_at,status,note)
      VALUES(@name,@sha,@started,SYSUTCDATETIME(),''skipped'',''Content already committed'');
    SET @run=SCOPE_IDENTITY();
    COMMIT;
    SELECT * FROM obs.pipeline_run WHERE run_id=@run;
    RETURN;
  END;
  SELECT @watermark=MAX(event_time) FROM silver.version_history;
  SET @max_time=@watermark;
  INSERT obs.pipeline_run(batch_name,sha256,started_at,finished_at,status) VALUES(@name,@sha,@started,@started,''ok'');
  SET @run=SCOPE_IDENTITY();
  INSERT obs.batch_manifest(sha256,batch_name,[bytes],processed_at,run_id) VALUES(@sha,@name,@byte_count,@started,@run);
  SET @batch=SCOPE_IDENTITY();
  DECLARE @n int,@raw varbinary(max),@errors nvarchar(max),@event varchar(80),@full_hash char(64),@semantic_hash char(64),
   @line varchar(80),@version int,@order varchar(80),@customer varchar(80),@product varchar(80),
   @event_time char(20),@created char(20),@channel varchar(15),@region varchar(2),@line_status varchar(12),
   @quantity int,@price bigint,@discount bigint,@bronze_id bigint,@disposition varchar(15),
   @seen_hash char(64),@seen_version char(64),@current int,@current_order varchar(80),@current_customer varchar(80),@current_product varchar(80);
  DECLARE stage_cursor CURSOR LOCAL FAST_FORWARD FOR
   SELECT line_number,raw_bytes,errors_json,event_id,full_hash,semantic_hash,line_id,source_version,order_id,customer_id,product_id,
          event_time,order_created_at,channel,region,status,quantity,unit_price_cents,discount_cents
   FROM #eventline_input ORDER BY line_number;
  OPEN stage_cursor;
  FETCH NEXT FROM stage_cursor INTO @n,@raw,@errors,@event,@full_hash,@semantic_hash,@line,@version,@order,@customer,@product,
   @event_time,@created,@channel,@region,@line_status,@quantity,@price,@discount;
  WHILE @@FETCH_STATUS=0
  BEGIN
   SET @read+=1;
   SET @disposition=''quarantined'';
   SET @seen_hash=NULL; SET @seen_version=NULL; SET @current=NULL;
   IF @errors IS NULL
   BEGIN
    SELECT @seen_hash=payload_hash FROM silver.event_registry WHERE event_id=@event;
    SELECT @seen_version=payload_hash FROM silver.version_history WHERE line_id=@line AND source_version=@version;
    SELECT @current=source_version,@current_order=order_id,@current_customer=customer_id,@current_product=product_id
    FROM silver.v_current WHERE line_id=@line;
    IF @seen_hash IS NOT NULL
    BEGIN
      IF @seen_hash=@full_hash BEGIN SET @disposition=''duplicate''; SET @exact+=1; END
      ELSE SET @errors=N''["event_id_payload_conflict"]'';
    END
    ELSE IF @seen_version IS NOT NULL
    BEGIN
      IF @seen_version=@semantic_hash BEGIN SET @disposition=''duplicate''; SET @semantic+=1; END
      ELSE SET @errors=N''["source_version_payload_conflict"]'';
    END
    ELSE IF @current IS NOT NULL AND (
      @current_order COLLATE Latin1_General_100_BIN2<>@order COLLATE Latin1_General_100_BIN2 OR
      @current_customer COLLATE Latin1_General_100_BIN2<>@customer COLLATE Latin1_General_100_BIN2 OR
      @current_product COLLATE Latin1_General_100_BIN2<>@product COLLATE Latin1_General_100_BIN2)
      SET @errors=N''["line_identity_conflict"]'';
    ELSE
      SET @disposition=CASE WHEN @current IS NULL OR @version>@current THEN ''applied'' ELSE ''stale'' END;
   END;
   INSERT bronze.delivery(batch_id,line_number,raw_bytes,event_id,disposition) VALUES(@batch,@n,@raw,@event,@disposition);
   SET @bronze_id=SCOPE_IDENTITY();
   IF @errors IS NOT NULL
   BEGIN
    INSERT bronze.quarantine VALUES(@bronze_id,@errors,SYSUTCDATETIME()); SET @q+=1;
   END
   ELSE IF @disposition=''duplicate''
   BEGIN
    IF @seen_hash IS NULL INSERT silver.event_registry VALUES(@event,@full_hash,@bronze_id);
   END
   ELSE
   BEGIN
    INSERT silver.event_registry VALUES(@event,@full_hash,@bronze_id);
    INSERT silver.version_history VALUES(@line,@version,@semantic_hash,@event,@bronze_id,@order,@customer,@product,
     @event_time,@created,@channel,@region,@line_status,@quantity,@price,@discount);
    SET @versions+=1;
    IF @watermark IS NOT NULL AND @event_time<@watermark SET @late+=1;
    IF @max_time IS NULL OR @event_time>@max_time SET @max_time=@event_time;
    IF @disposition=''stale'' SET @stale+=1;
    ELSE
    BEGIN
      IF @current IS NULL INSERT silver.current_version VALUES(@line,@version);
      ELSE UPDATE silver.current_version SET source_version=@version WHERE line_id=@line;
      IF NOT EXISTS(SELECT 1 FROM @touched WHERE line_id=@line) INSERT @touched VALUES(@line);
    END;
   END;
   FETCH NEXT FROM stage_cursor INTO @n,@raw,@errors,@event,@full_hash,@semantic_hash,@line,@version,@order,@customer,@product,
    @event_time,@created,@channel,@region,@line_status,@quantity,@price,@discount;
  END;
  CLOSE stage_cursor; DEALLOCATE stage_cursor;

  INSERT @affected SELECT DISTINCT f.date_key,f.channel,f.region
    FROM gold.fact_order_line f JOIN @touched t ON f.line_id=t.line_id;
  INSERT @affected SELECT DISTINCT e.date_key,e.channel,e.region
    FROM gold.v_expected_fact e JOIN @touched t ON e.line_id=t.line_id
    WHERE NOT EXISTS(SELECT 1 FROM @affected a WHERE a.date_key=e.date_key AND a.channel=e.channel AND a.region=e.region);
  INSERT gold.dim_date SELECT DISTINCT e.date_key FROM gold.v_expected_fact e JOIN @touched t ON e.line_id=t.line_id
    WHERE NOT EXISTS(SELECT 1 FROM gold.dim_date d WHERE d.date_key=e.date_key);
  UPDATE f SET source_version=e.source_version,order_id=e.order_id,customer_id=e.customer_id,product_id=e.product_id,
    date_key=e.date_key,channel=e.channel,region=e.region,status=e.status,quantity=e.quantity,gross_cents=e.gross_cents,
    discount_cents=e.discount_cents,booked_revenue_cents=e.booked_revenue_cents
    FROM gold.fact_order_line f JOIN gold.v_expected_fact e ON f.line_id=e.line_id JOIN @touched t ON f.line_id=t.line_id;
  INSERT gold.fact_order_line SELECT e.* FROM gold.v_expected_fact e JOIN @touched t ON e.line_id=t.line_id
    WHERE NOT EXISTS(SELECT 1 FROM gold.fact_order_line f WHERE f.line_id=e.line_id);
  DELETE m FROM gold.mart_daily_channel_region m JOIN @affected a
    ON m.date_key=a.date_key AND m.channel=a.channel AND m.region=a.region;
  INSERT gold.mart_daily_channel_region SELECT m.* FROM gold.v_expected_mart m JOIN @affected a
    ON m.date_key=a.date_key AND m.channel=a.channel AND m.region=a.region;
  SELECT @updated=COUNT(*) FROM @touched; SELECT @groups=COUNT(*) FROM @affected;
  SET @status=CASE WHEN @read>0 AND CAST(@q AS decimal(19,7))/NULLIF(@read,0)>@budget THEN ''warning'' ELSE ''ok'' END;
  UPDATE obs.pipeline_run SET finished_at=SYSUTCDATETIME(),duration_ms=DATEDIFF(millisecond,@started,SYSUTCDATETIME()),
    status=@status,read_rows=@read,inserted_versions=@versions,updated_lines=@updated,exact_duplicates=@exact,
    semantic_duplicates=@semantic,stale_versions=@stale,late_arrivals=@late,quarantined=@q,mart_groups_rebuilt=@groups,
    max_event_time=@max_time,note=''Validated synthetic micro-batch'' WHERE run_id=@run;
  COMMIT;
  SELECT * FROM obs.pipeline_run WHERE run_id=@run;
 END TRY
 BEGIN CATCH
  IF XACT_STATE()<>0 ROLLBACK;
  INSERT obs.pipeline_run(batch_name,sha256,started_at,finished_at,status,note)
   VALUES(@name,@sha,@started,SYSUTCDATETIME(),''failed'',CONCAT(''SQL error '',ERROR_NUMBER()));
  THROW;
 END CATCH;
END;';

EXEC sys.sp_executesql N'-- An independent reconciliation surfaces errors as result rows; empty = passed.
CREATE OR ALTER PROCEDURE obs.verify_warehouse
AS
BEGIN
 SET NOCOUNT ON;
 DECLARE @issues table(problem varchar(100));
 IF EXISTS(SELECT line_id,MAX(source_version) AS source_version FROM silver.version_history GROUP BY line_id
   EXCEPT SELECT line_id,source_version FROM silver.current_version) INSERT @issues VALUES(''Silver current is not max version'');
 IF EXISTS(SELECT * FROM gold.v_expected_fact EXCEPT SELECT * FROM gold.fact_order_line)
   OR EXISTS(SELECT * FROM gold.fact_order_line EXCEPT SELECT * FROM gold.v_expected_fact) INSERT @issues VALUES(''Gold fact does not match silver current'');
 IF EXISTS(SELECT * FROM gold.v_expected_mart EXCEPT SELECT * FROM gold.mart_daily_channel_region)
   OR EXISTS(SELECT * FROM gold.mart_daily_channel_region EXCEPT SELECT * FROM gold.v_expected_mart) INSERT @issues VALUES(''Gold mart does not reconcile'');
 IF EXISTS(SELECT 1 FROM bronze.delivery d LEFT JOIN bronze.quarantine q ON d.bronze_id=q.bronze_id
   WHERE (d.disposition=''quarantined'' AND q.bronze_id IS NULL) OR (d.disposition<>''quarantined'' AND q.bronze_id IS NOT NULL))
   INSERT @issues VALUES(''Quarantine disposition mismatch'');
 IF EXISTS(SELECT 1 FROM obs.batch_manifest m JOIN obs.pipeline_run r ON m.run_id=r.run_id
   LEFT JOIN bronze.delivery b ON m.batch_id=b.batch_id GROUP BY m.batch_id,r.read_rows,r.inserted_versions,r.exact_duplicates,
      r.semantic_duplicates,r.quarantined,r.stale_versions
   HAVING COUNT(b.bronze_id)<>r.read_rows OR r.read_rows<>r.inserted_versions+r.exact_duplicates+r.semantic_duplicates+r.quarantined
     OR SUM(CASE WHEN b.disposition=''stale'' THEN 1 ELSE 0 END)<>r.stale_versions
     OR SUM(CASE WHEN b.disposition=''quarantined'' THEN 1 ELSE 0 END)<>r.quarantined
     OR SUM(CASE WHEN b.disposition=''duplicate'' THEN 1 ELSE 0 END)<>r.exact_duplicates+r.semantic_duplicates
     OR SUM(CASE WHEN b.disposition IN (''applied'',''stale'') THEN 1 ELSE 0 END)<>r.inserted_versions)
   INSERT @issues VALUES(''Batch accounting mismatch'');
 IF EXISTS(SELECT v.line_id FROM silver.version_history v JOIN bronze.delivery b ON v.bronze_id=b.bronze_id
   WHERE b.disposition NOT IN (''applied'',''stale'') OR v.event_id<>b.event_id COLLATE Latin1_General_100_BIN2) INSERT @issues VALUES(''Silver source mismatch'');
 IF EXISTS(SELECT line_id FROM gold.fact_order_line EXCEPT SELECT line_id FROM obs.v_lineage) INSERT @issues VALUES(''Lineage missing'');
 SELECT problem FROM @issues;
END;';

EXEC sys.sp_executesql N'SELECT DB_NAME() AS connected_database, CASE WHEN OBJECT_ID(''obs.ingest_batch'',''P'') IS NOT NULL AND OBJECT_ID(''obs.verify_warehouse'',''P'') IS NOT NULL AND (SELECT COUNT(*) FROM gold.dim_product)=50 THEN ''SCHEMA INSTALLED'' ELSE ''CHECK FAILED'' END AS installation_status;';

END TRY
BEGIN CATCH
 THROW;
END CATCH;

-- A validated staging temp table #eventline_input is supplied by the same ODBC session.
-- Preserve deterministic first accepted semantics; run once per immutable micro-batch.
CREATE OR ALTER PROCEDURE obs.ingest_batch
 @name nvarchar(260),@sha char(64),@byte_count bigint,@budget decimal(8,7)=0.02
AS
BEGIN
 SET NOCOUNT ON;
 SET XACT_ABORT ON;
 IF OBJECT_ID('tempdb..#eventline_input') IS NULL THROW 51001,'Missing validated staging input',1;
 IF @budget<0 OR @budget>1 THROW 51002,'Invalid quarantine budget',1;
 DECLARE @started datetime2(3)=SYSUTCDATETIME(),@run bigint,@batch bigint,@lock int,
 @read int=0,@versions int=0,@exact int=0,@semantic int=0,@stale int=0,@late int=0,@q int=0,
 @updated int=0,@groups int=0,@watermark char(20),@max_time char(20),@status varchar(10);
 DECLARE @touched table(line_id varchar(80) COLLATE Latin1_General_100_BIN2 PRIMARY KEY);
 DECLARE @affected table(date_key char(10),channel varchar(15),region varchar(2),PRIMARY KEY(date_key,channel,region));
 BEGIN TRY
  BEGIN TRANSACTION;
  EXEC @lock=sys.sp_getapplock @Resource='eventline-serial-writer',@LockMode='Exclusive',@LockOwner='Transaction',@LockTimeout=10000;
  IF @lock<0 THROW 51003,'Concurrent ingestion lock unavailable',1;
  IF EXISTS(SELECT 1 FROM obs.batch_manifest WHERE sha256=@sha)
  BEGIN
    INSERT obs.pipeline_run(batch_name,sha256,started_at,finished_at,status,note)
      VALUES(@name,@sha,@started,SYSUTCDATETIME(),'skipped','Content already committed');
    SET @run=SCOPE_IDENTITY();
    COMMIT;
    SELECT * FROM obs.pipeline_run WHERE run_id=@run;
    RETURN;
  END;
  SELECT @watermark=MAX(event_time) FROM silver.version_history;
  SET @max_time=@watermark;
  INSERT obs.pipeline_run(batch_name,sha256,started_at,finished_at,status) VALUES(@name,@sha,@started,@started,'ok');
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
   SET @disposition='quarantined';
   SET @seen_hash=NULL; SET @seen_version=NULL; SET @current=NULL;
   IF @errors IS NULL
   BEGIN
    SELECT @seen_hash=payload_hash FROM silver.event_registry WHERE event_id=@event;
    SELECT @seen_version=payload_hash FROM silver.version_history WHERE line_id=@line AND source_version=@version;
    SELECT @current=source_version,@current_order=order_id,@current_customer=customer_id,@current_product=product_id
    FROM silver.v_current WHERE line_id=@line;
    IF @seen_hash IS NOT NULL
    BEGIN
      IF @seen_hash=@full_hash BEGIN SET @disposition='duplicate'; SET @exact+=1; END
      ELSE SET @errors=N'["event_id_payload_conflict"]';
    END
    ELSE IF @seen_version IS NOT NULL
    BEGIN
      IF @seen_version=@semantic_hash BEGIN SET @disposition='duplicate'; SET @semantic+=1; END
      ELSE SET @errors=N'["source_version_payload_conflict"]';
    END
    ELSE IF @current IS NOT NULL AND (
      @current_order COLLATE Latin1_General_100_BIN2<>@order COLLATE Latin1_General_100_BIN2 OR
      @current_customer COLLATE Latin1_General_100_BIN2<>@customer COLLATE Latin1_General_100_BIN2 OR
      @current_product COLLATE Latin1_General_100_BIN2<>@product COLLATE Latin1_General_100_BIN2)
      SET @errors=N'["line_identity_conflict"]';
    ELSE
      SET @disposition=CASE WHEN @current IS NULL OR @version>@current THEN 'applied' ELSE 'stale' END;
   END;
   INSERT bronze.delivery(batch_id,line_number,raw_bytes,event_id,disposition) VALUES(@batch,@n,@raw,@event,@disposition);
   SET @bronze_id=SCOPE_IDENTITY();
   IF @errors IS NOT NULL
   BEGIN
    INSERT bronze.quarantine VALUES(@bronze_id,@errors,SYSUTCDATETIME()); SET @q+=1;
   END
   ELSE IF @disposition='duplicate'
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
    IF @disposition='stale' SET @stale+=1;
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
  SET @status=CASE WHEN @read>0 AND CAST(@q AS decimal(19,7))/NULLIF(@read,0)>@budget THEN 'warning' ELSE 'ok' END;
  UPDATE obs.pipeline_run SET finished_at=SYSUTCDATETIME(),duration_ms=DATEDIFF(millisecond,@started,SYSUTCDATETIME()),
    status=@status,read_rows=@read,inserted_versions=@versions,updated_lines=@updated,exact_duplicates=@exact,
    semantic_duplicates=@semantic,stale_versions=@stale,late_arrivals=@late,quarantined=@q,mart_groups_rebuilt=@groups,
    max_event_time=@max_time,note='Validated synthetic micro-batch' WHERE run_id=@run;
  COMMIT;
  SELECT * FROM obs.pipeline_run WHERE run_id=@run;
 END TRY
 BEGIN CATCH
  IF XACT_STATE()<>0 ROLLBACK;
  INSERT obs.pipeline_run(batch_name,sha256,started_at,finished_at,status,note)
   VALUES(@name,@sha,@started,SYSUTCDATETIME(),'failed',CONCAT('SQL error ',ERROR_NUMBER()));
  THROW;
 END CATCH;
END;
GO

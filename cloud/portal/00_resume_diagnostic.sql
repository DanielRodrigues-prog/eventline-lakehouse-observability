-- READ ONLY against the exact approved dedicated Azure SQL demo database.
-- Counts only known Eventline tables; does not select raw rows or change state.
SET NOCOUNT ON;
IF DB_NAME() IN ('master','tempdb','model','msdb') THROW 51300,'Refusing a system database',1;

DECLARE @targets TABLE(
 ordinal int PRIMARY KEY, object_name nvarchar(260), object_type varchar(2),
 role_name varchar(20), catalog_max int NULL
);
INSERT @targets VALUES
 (1,N'obs.pipeline_run','U','business',NULL),
 (2,N'obs.batch_manifest','U','business',NULL),
 (3,N'bronze.delivery','U','business',NULL),
 (4,N'bronze.quarantine','U','business',NULL),
 (5,N'silver.event_registry','U','business',NULL),
 (6,N'silver.version_history','U','business',NULL),
 (7,N'silver.current_version','U','business',NULL),
 (8,N'gold.dim_product','U','catalog',50),
 (9,N'gold.dim_channel','U','catalog',3),
 (10,N'gold.dim_region','U','catalog',5),
 (11,N'gold.dim_date','U','business',NULL),
 (12,N'gold.fact_order_line','U','business',NULL),
 (13,N'gold.mart_daily_channel_region','U','business',NULL),
 (14,N'silver.v_current','V','view',NULL),
 (15,N'gold.v_expected_fact','V','view',NULL),
 (16,N'gold.v_expected_mart','V','view',NULL),
 (17,N'obs.v_lineage','V','view',NULL),
 (18,N'obs.ingest_batch','P','procedure',NULL),
 (19,N'obs.verify_warehouse','P','procedure',NULL);
DECLARE @result TABLE(ordinal int PRIMARY KEY,object_name nvarchar(260),object_type varchar(2),
 role_name varchar(20),catalog_max int NULL,object_present bit,row_count bigint NULL);
DECLARE @ordinal int,@name nvarchar(260),@type varchar(2),@role varchar(20),@max int,@n bigint,
        @obj int,@quoted nvarchar(520),@sql nvarchar(max);
DECLARE targets_cursor CURSOR LOCAL FAST_FORWARD FOR
 SELECT ordinal,object_name,object_type,role_name,catalog_max FROM @targets ORDER BY ordinal;
OPEN targets_cursor;
FETCH NEXT FROM targets_cursor INTO @ordinal,@name,@type,@role,@max;
WHILE @@FETCH_STATUS=0
BEGIN
 SET @obj=OBJECT_ID(@name,@type);
 SET @n=NULL;
 IF @obj IS NOT NULL AND @type='U'
 BEGIN
    SET @quoted=QUOTENAME(PARSENAME(@name,2))+N'.'+QUOTENAME(PARSENAME(@name,1));
    SET @sql=N'SELECT @n=COUNT_BIG(*) FROM '+@quoted;
    EXEC sys.sp_executesql @sql,N'@n bigint OUTPUT',@n=@n OUTPUT;
 END;
 INSERT @result VALUES(@ordinal,@name,@type,@role,@max,
      CASE WHEN @obj IS NULL THEN 0 ELSE 1 END,@n);
 FETCH NEXT FROM targets_cursor INTO @ordinal,@name,@type,@role,@max;
END;
CLOSE targets_cursor; DEALLOCATE targets_cursor;

DECLARE @version_present bit=CASE WHEN OBJECT_ID('silver.version_history','U') IS NULL THEN 0 ELSE 1 END;
DECLARE @check_ok bit=CASE WHEN EXISTS(
 SELECT 1 FROM sys.check_constraints
 WHERE parent_object_id=OBJECT_ID('silver.version_history','U')
   AND name='CK_version_history_discount' AND is_disabled=0 AND is_not_trusted=0
) THEN 1 ELSE 0 END;
DECLARE @database_control int=HAS_PERMS_BY_NAME(DB_NAME(),'DATABASE','CONTROL');
DECLARE @action varchar(100)=CASE
 WHEN COALESCE(@database_control,0)<>1 THEN 'HOLD: insufficient metadata assurance'
 WHEN EXISTS(SELECT 1 FROM @result WHERE role_name='business' AND row_count>0)
      THEN 'HOLD: persistent Eventline data or audit history exists'
 WHEN EXISTS(SELECT 1 FROM @result WHERE role_name='catalog' AND row_count>catalog_max)
      THEN 'HOLD: unexpected catalog state'
 WHEN @version_present=1 AND @check_ok=0 THEN 'HOLD: existing Silver table lacks corrected trusted constraint'
 ELSE 'EMPTY/PARTIAL: corrected idempotent install may resume after owner review'
 END;
SELECT DB_NAME() AS connected_database,@action AS assessment,
       object_name,object_type,role_name,object_present,row_count,
       CASE WHEN object_name=N'silver.version_history' THEN @check_ok ELSE NULL END AS corrected_discount_check_present
FROM @result ORDER BY ordinal;

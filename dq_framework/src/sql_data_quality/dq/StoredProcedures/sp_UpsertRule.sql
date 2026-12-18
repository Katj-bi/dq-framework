/*
  Create or update a rule, matched on EntityId + RuleName. Returns the RuleId.
  Validates that table-scope rules (row_count, freshness) are not set to Quarantine,
  and that the parameters needed by each rule type are present.
*/
CREATE PROCEDURE [dq].[sp_UpsertRule]
     @EntityId      INT
    ,@RuleName      NVARCHAR(200)
    ,@RuleTypeCode  VARCHAR(30)
    ,@Columns       NVARCHAR(500)  = NULL
    ,@Parameters    NVARCHAR(MAX)  = NULL
    ,@Action        VARCHAR(10)
    ,@Description   NVARCHAR(1000) = NULL
    ,@IsActive      BIT            = 1
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @Scope VARCHAR(10) = (SELECT [Scope] FROM [dq].[RuleType] WHERE [RuleTypeCode] = @RuleTypeCode);

    IF NOT EXISTS (SELECT 1 FROM [dq].[Entity] WHERE [EntityId] = @EntityId)
        THROW 50001, 'Unknown EntityId.', 1;
    IF @Scope IS NULL
        THROW 50002, 'Unknown RuleTypeCode. See dq.RuleType.', 1;
    IF @Action NOT IN ('Stop', 'Quarantine', 'Warn')
        THROW 50003, 'Action must be Stop, Quarantine or Warn.', 1;
    IF @Scope = 'Table' AND @Action = 'Quarantine'
        THROW 50004, 'Table-level rules (row_count, freshness) can only use Stop or Warn.', 1;
    IF @Parameters IS NOT NULL AND ISJSON(@Parameters) = 0
        THROW 50005, 'Parameters must be valid JSON.', 1;
    IF @RuleTypeCode IN ('not_null', 'unique', 'allowed_values', 'range', 'freshness') AND NULLIF(LTRIM(@Columns), '') IS NULL
        THROW 50006, 'This rule type needs @Columns.', 1;
    IF @RuleTypeCode = 'allowed_values' AND JSON_QUERY(@Parameters, '$.values') IS NULL
        THROW 50007, 'allowed_values needs {"values": [...]}.', 1;
    IF @RuleTypeCode IN ('range', 'row_count') AND JSON_VALUE(@Parameters, '$.min') IS NULL AND JSON_VALUE(@Parameters, '$.max') IS NULL
        THROW 50008, 'range and row_count need at least one of {"min": ..., "max": ...}.', 1;
    IF @RuleTypeCode = 'freshness' AND JSON_VALUE(@Parameters, '$.max_age_hours') IS NULL
        THROW 50009, 'freshness needs {"max_age_hours": ...}.', 1;
    IF @RuleTypeCode = 'custom_sql' AND NULLIF(JSON_VALUE(@Parameters, '$.expression'), '') IS NULL
        THROW 50010, 'custom_sql needs {"expression": "..."}.', 1;

    DECLARE @RuleId INT = (SELECT [RuleId] FROM [dq].[Rule] WHERE [EntityId] = @EntityId AND [RuleName] = @RuleName);

    IF @RuleId IS NULL
    BEGIN
        INSERT INTO [dq].[Rule] ([EntityId], [RuleName], [RuleTypeCode], [Columns], [Parameters], [Action], [Description], [IsActive])
        VALUES (@EntityId, @RuleName, @RuleTypeCode, @Columns, @Parameters, @Action, @Description, @IsActive);
        SET @RuleId = CAST(SCOPE_IDENTITY() AS INT);
    END
    ELSE
    BEGIN
        UPDATE [dq].[Rule]
        SET [RuleTypeCode] = @RuleTypeCode, [Columns] = @Columns, [Parameters] = @Parameters, [Action] = @Action,
            [Description] = @Description, [IsActive] = @IsActive, [ModifiedAt] = SYSUTCDATETIME()
        WHERE [RuleId] = @RuleId;
    END

    SELECT @RuleId AS [RuleId];
END
GO

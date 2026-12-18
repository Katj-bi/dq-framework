/* Generated from src/sql_data_quality. Run once in the Fabric SQL database query editor on an empty database. For updates, publish the SQL project instead. */

-- ===== Security/dq.sql =====
CREATE SCHEMA [dq]
    AUTHORIZATION [dbo];
GO

-- ===== dq/Tables/RuleType.sql =====
/*
  Lookup of supported rule types. Seeded by scripts\PostDeployment.sql.
  Scope:
    Row   - evaluated per row; failing rows can be quarantined.
    Table - evaluated once per load (row count, freshness); can only Stop or Warn.
*/
CREATE TABLE [dq].[RuleType]
(
    [RuleTypeCode]      VARCHAR(30)    NOT NULL,
    [Scope]             VARCHAR(10)    NOT NULL,
    [Description]       NVARCHAR(400)  NOT NULL,
    [ParameterExample]  NVARCHAR(400)  NULL,
    CONSTRAINT [PK_RuleType] PRIMARY KEY CLUSTERED ([RuleTypeCode]),
    CONSTRAINT [CK_RuleType_Scope] CHECK ([Scope] IN ('Row', 'Table'))
);
GO

-- ===== dq/Tables/Entity.sql =====
/*
  One row per Silver table that is checked on its way from Bronze to Silver.
  KeyColumns: comma-separated business key, used for sample keys in warnings.
*/
CREATE TABLE [dq].[Entity]
(
    [EntityId]        INT            IDENTITY (1, 1) NOT NULL,
    [WorkspaceName]   NVARCHAR(200)  NOT NULL,
    [LakehouseName]   NVARCHAR(200)  NOT NULL,
    [SchemaName]      NVARCHAR(128)  NOT NULL CONSTRAINT [DF_Entity_SchemaName] DEFAULT ('dbo'),
    [TableName]       NVARCHAR(128)  NOT NULL,
    [KeyColumns]      NVARCHAR(500)  NULL,
    [Description]     NVARCHAR(1000) NULL,
    [IsActive]        BIT            NOT NULL CONSTRAINT [DF_Entity_IsActive] DEFAULT (1),
    [CreatedAt]       DATETIME2(3)   NOT NULL CONSTRAINT [DF_Entity_CreatedAt] DEFAULT (SYSUTCDATETIME()),
    [ModifiedAt]      DATETIME2(3)   NOT NULL CONSTRAINT [DF_Entity_ModifiedAt] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_Entity] PRIMARY KEY CLUSTERED ([EntityId]),
    CONSTRAINT [UQ_Entity_Table] UNIQUE ([WorkspaceName], [LakehouseName], [SchemaName], [TableName])
);
GO

-- ===== dq/Tables/Rule.sql =====
/*
  One row per data quality rule on a Silver entity.

  Columns    : column(s) the rule applies to. Comma-separated for multi-column unique.
  Parameters : JSON, depends on RuleTypeCode (see dq.RuleType.ParameterExample).
  Action     : Stop       - fail the whole load, nothing is written to Silver.
               Quarantine - failing rows go to the quarantine table and are left out of Silver.
               Warn       - all rows continue; result is logged in dq.Warning.
*/
CREATE TABLE [dq].[Rule]
(
    [RuleId]          INT            IDENTITY (1, 1) NOT NULL,
    [EntityId]        INT            NOT NULL,
    [RuleName]        NVARCHAR(200)  NOT NULL,
    [RuleTypeCode]    VARCHAR(30)    NOT NULL,
    [Columns]         NVARCHAR(500)  NULL,
    [Parameters]      NVARCHAR(MAX)  NULL,
    [Action]          VARCHAR(10)    NOT NULL,
    [Description]     NVARCHAR(1000) NULL,
    [IsActive]        BIT            NOT NULL CONSTRAINT [DF_Rule_IsActive] DEFAULT (1),
    [CreatedAt]       DATETIME2(3)   NOT NULL CONSTRAINT [DF_Rule_CreatedAt] DEFAULT (SYSUTCDATETIME()),
    [ModifiedAt]      DATETIME2(3)   NOT NULL CONSTRAINT [DF_Rule_ModifiedAt] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_Rule] PRIMARY KEY CLUSTERED ([RuleId]),
    CONSTRAINT [UQ_Rule_EntityRuleName] UNIQUE ([EntityId], [RuleName]),
    CONSTRAINT [FK_Rule_Entity] FOREIGN KEY ([EntityId]) REFERENCES [dq].[Entity] ([EntityId]),
    CONSTRAINT [FK_Rule_RuleType] FOREIGN KEY ([RuleTypeCode]) REFERENCES [dq].[RuleType] ([RuleTypeCode]),
    CONSTRAINT [CK_Rule_Action] CHECK ([Action] IN ('Stop', 'Quarantine', 'Warn')),
    CONSTRAINT [CK_Rule_Parameters] CHECK ([Parameters] IS NULL OR ISJSON([Parameters]) = 1)
);
GO
CREATE NONCLUSTERED INDEX [IX_Rule_EntityId_IsActive] ON [dq].[Rule] ([EntityId], [IsActive]);
GO

-- ===== dq/Tables/Run.sql =====
/*
  One row per data quality run of one entity (one Bronze -> Silver load).
  Status: Running, Succeeded, Warning (passed with warnings or quarantined rows), Failed.
*/
CREATE TABLE [dq].[Run]
(
    [RunId]            BIGINT         IDENTITY (1, 1) NOT NULL,
    [EntityId]         INT            NOT NULL,
    [PipelineRunId]    NVARCHAR(100)  NULL,
    [StartedAt]        DATETIME2(3)   NOT NULL CONSTRAINT [DF_Run_StartedAt] DEFAULT (SYSUTCDATETIME()),
    [EndedAt]          DATETIME2(3)   NULL,
    [Status]           VARCHAR(10)    NOT NULL CONSTRAINT [DF_Run_Status] DEFAULT ('Running'),
    [RowsRead]         BIGINT         NULL,
    [RowsPassed]       BIGINT         NULL,
    [RowsQuarantined]  BIGINT         NULL,
    [ErrorMessage]     NVARCHAR(MAX)  NULL,
    CONSTRAINT [PK_Run] PRIMARY KEY CLUSTERED ([RunId]),
    CONSTRAINT [FK_Run_Entity] FOREIGN KEY ([EntityId]) REFERENCES [dq].[Entity] ([EntityId]),
    CONSTRAINT [CK_Run_Status] CHECK ([Status] IN ('Running', 'Succeeded', 'Warning', 'Failed'))
);
GO
CREATE NONCLUSTERED INDEX [IX_Run_EntityId_StartedAt] ON [dq].[Run] ([EntityId], [StartedAt]);
GO

-- ===== dq/Tables/RuleResult.sql =====
/*
  One row per rule evaluated in a run.
  Action is copied from dq.Rule at run time, so history is kept if the rule changes later.
  Status: Passed, Failed, Error (the rule itself could not be evaluated).
*/
CREATE TABLE [dq].[RuleResult]
(
    [RuleResultId]   BIGINT         IDENTITY (1, 1) NOT NULL,
    [RunId]          BIGINT         NOT NULL,
    [RuleId]         INT            NOT NULL,
    [Action]         VARCHAR(10)    NOT NULL,
    [Status]         VARCHAR(10)    NOT NULL,
    [RowsChecked]    BIGINT         NULL,
    [RowsFailed]     BIGINT         NULL,
    [ObservedValue]  NVARCHAR(400)  NULL,
    [Message]        NVARCHAR(MAX)  NULL,
    [EvaluatedAt]    DATETIME2(3)   NOT NULL CONSTRAINT [DF_RuleResult_EvaluatedAt] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_RuleResult] PRIMARY KEY CLUSTERED ([RuleResultId]),
    CONSTRAINT [FK_RuleResult_Run] FOREIGN KEY ([RunId]) REFERENCES [dq].[Run] ([RunId]),
    CONSTRAINT [FK_RuleResult_Rule] FOREIGN KEY ([RuleId]) REFERENCES [dq].[Rule] ([RuleId]),
    CONSTRAINT [CK_RuleResult_Action] CHECK ([Action] IN ('Stop', 'Quarantine', 'Warn')),
    CONSTRAINT [CK_RuleResult_Status] CHECK ([Status] IN ('Passed', 'Failed', 'Error'))
);
GO
CREATE NONCLUSTERED INDEX [IX_RuleResult_RunId] ON [dq].[RuleResult] ([RunId]);
GO

-- ===== dq/Tables/Warning.sql =====
/*
  One row per failed Warn rule in a run. Rows are not stopped or quarantined,
  only logged here. SampleKeys is a JSON array of key values of failing rows (capped by the engine).
*/
CREATE TABLE [dq].[Warning]
(
    [WarningId]      BIGINT         IDENTITY (1, 1) NOT NULL,
    [RuleResultId]   BIGINT         NOT NULL,
    [RunId]          BIGINT         NOT NULL,
    [RuleId]         INT            NOT NULL,
    [RowsFailed]     BIGINT         NULL,
    [SampleKeys]     NVARCHAR(MAX)  NULL,
    [Message]        NVARCHAR(MAX)  NULL,
    [LoggedAt]       DATETIME2(3)   NOT NULL CONSTRAINT [DF_Warning_LoggedAt] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_Warning] PRIMARY KEY CLUSTERED ([WarningId]),
    CONSTRAINT [FK_Warning_RuleResult] FOREIGN KEY ([RuleResultId]) REFERENCES [dq].[RuleResult] ([RuleResultId]),
    CONSTRAINT [FK_Warning_Run] FOREIGN KEY ([RunId]) REFERENCES [dq].[Run] ([RunId]),
    CONSTRAINT [FK_Warning_Rule] FOREIGN KEY ([RuleId]) REFERENCES [dq].[Rule] ([RuleId]),
    CONSTRAINT [CK_Warning_SampleKeys] CHECK ([SampleKeys] IS NULL OR ISJSON([SampleKeys]) = 1)
);
GO
CREATE NONCLUSTERED INDEX [IX_Warning_RunId] ON [dq].[Warning] ([RunId]);
GO

-- ===== dq/StoredProcedures/sp_EndRun.sql =====
/*
  Close a run with its final status and row counts.
*/
CREATE PROCEDURE [dq].[sp_EndRun]
     @RunId            BIGINT
    ,@Status           VARCHAR(10)
    ,@RowsPassed       BIGINT        = NULL
    ,@RowsQuarantined  BIGINT        = NULL
    ,@ErrorMessage     NVARCHAR(MAX) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE [dq].[Run]
    SET [Status] = @Status, [EndedAt] = SYSUTCDATETIME(),
        [RowsPassed] = @RowsPassed, [RowsQuarantined] = @RowsQuarantined, [ErrorMessage] = @ErrorMessage
    WHERE [RunId] = @RunId;

    IF @@ROWCOUNT = 0
        THROW 50012, 'Unknown RunId.', 1;
END
GO

-- ===== dq/StoredProcedures/sp_GetActiveRules.sql =====
/*
  Active rules for one entity, with the scope of each rule type.
  Table-scope rules come first so a failing Stop rule is found before row checks run.
*/
CREATE PROCEDURE [dq].[sp_GetActiveRules]
    @EntityId INT
AS
BEGIN
    SET NOCOUNT ON;

    SELECT r.[RuleId], r.[RuleName], r.[RuleTypeCode], rt.[Scope], r.[Columns], r.[Parameters], r.[Action]
    FROM [dq].[Rule] AS r
    INNER JOIN [dq].[RuleType] AS rt ON rt.[RuleTypeCode] = r.[RuleTypeCode]
    WHERE r.[EntityId] = @EntityId AND r.[IsActive] = 1
    ORDER BY CASE rt.[Scope] WHEN 'Table' THEN 0 ELSE 1 END, r.[RuleId];
END
GO

-- ===== dq/StoredProcedures/sp_GetEntity.sql =====
/*
  Look up an active entity by its location. Used by the rule engine at the start of a load.
*/
CREATE PROCEDURE [dq].[sp_GetEntity]
     @WorkspaceName  NVARCHAR(200)
    ,@LakehouseName  NVARCHAR(200)
    ,@SchemaName     NVARCHAR(128) = 'dbo'
    ,@TableName      NVARCHAR(128)
AS
BEGIN
    SET NOCOUNT ON;

    SELECT [EntityId], [WorkspaceName], [LakehouseName], [SchemaName], [TableName], [KeyColumns]
    FROM [dq].[Entity]
    WHERE [WorkspaceName] = @WorkspaceName AND [LakehouseName] = @LakehouseName
      AND [SchemaName] = @SchemaName AND [TableName] = @TableName
      AND [IsActive] = 1;
END
GO

-- ===== dq/StoredProcedures/sp_LogRuleResult.sql =====
/*
  Log the result of one rule in a run. The rule's current Action is copied onto the result.
  A failed Warn rule also gets a row in dq.Warning. Returns the RuleResultId.
*/
CREATE PROCEDURE [dq].[sp_LogRuleResult]
     @RunId          BIGINT
    ,@RuleId         INT
    ,@Status         VARCHAR(10)
    ,@RowsChecked    BIGINT        = NULL
    ,@RowsFailed     BIGINT        = NULL
    ,@ObservedValue  NVARCHAR(400) = NULL
    ,@Message        NVARCHAR(MAX) = NULL
    ,@SampleKeys     NVARCHAR(MAX) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @Action VARCHAR(10) = (SELECT [Action] FROM [dq].[Rule] WHERE [RuleId] = @RuleId);
    IF @Action IS NULL
        THROW 50011, 'Unknown RuleId.', 1;

    DECLARE @RuleResultId BIGINT;

    BEGIN TRANSACTION;

    INSERT INTO [dq].[RuleResult] ([RunId], [RuleId], [Action], [Status], [RowsChecked], [RowsFailed], [ObservedValue], [Message])
    VALUES (@RunId, @RuleId, @Action, @Status, @RowsChecked, @RowsFailed, @ObservedValue, @Message);
    SET @RuleResultId = CAST(SCOPE_IDENTITY() AS BIGINT);

    IF @Action = 'Warn' AND @Status = 'Failed'
        INSERT INTO [dq].[Warning] ([RuleResultId], [RunId], [RuleId], [RowsFailed], [SampleKeys], [Message])
        VALUES (@RuleResultId, @RunId, @RuleId, @RowsFailed, @SampleKeys, @Message);

    COMMIT TRANSACTION;

    SELECT @RuleResultId AS [RuleResultId];
END
GO

-- ===== dq/StoredProcedures/sp_StartRun.sql =====
/*
  Open a run for an entity. Returns the RunId.
*/
CREATE PROCEDURE [dq].[sp_StartRun]
     @EntityId       INT
    ,@PipelineRunId  NVARCHAR(100) = NULL
    ,@RowsRead       BIGINT        = NULL
AS
BEGIN
    SET NOCOUNT ON;

    INSERT INTO [dq].[Run] ([EntityId], [PipelineRunId], [RowsRead])
    VALUES (@EntityId, @PipelineRunId, @RowsRead);

    SELECT CAST(SCOPE_IDENTITY() AS BIGINT) AS [RunId];
END
GO

-- ===== dq/StoredProcedures/sp_UpsertEntity.sql =====
/*
  Register or update a Silver entity. Returns the EntityId.
*/
CREATE PROCEDURE [dq].[sp_UpsertEntity]
     @WorkspaceName  NVARCHAR(200)
    ,@LakehouseName  NVARCHAR(200)
    ,@SchemaName     NVARCHAR(128) = 'dbo'
    ,@TableName      NVARCHAR(128)
    ,@KeyColumns     NVARCHAR(500)  = NULL
    ,@Description    NVARCHAR(1000) = NULL
    ,@IsActive       BIT            = 1
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @EntityId INT = (
        SELECT [EntityId] FROM [dq].[Entity]
        WHERE [WorkspaceName] = @WorkspaceName AND [LakehouseName] = @LakehouseName
          AND [SchemaName] = @SchemaName AND [TableName] = @TableName
    );

    IF @EntityId IS NULL
    BEGIN
        INSERT INTO [dq].[Entity] ([WorkspaceName], [LakehouseName], [SchemaName], [TableName], [KeyColumns], [Description], [IsActive])
        VALUES (@WorkspaceName, @LakehouseName, @SchemaName, @TableName, @KeyColumns, @Description, @IsActive);
        SET @EntityId = CAST(SCOPE_IDENTITY() AS INT);
    END
    ELSE
    BEGIN
        UPDATE [dq].[Entity]
        SET [KeyColumns] = @KeyColumns, [Description] = @Description, [IsActive] = @IsActive, [ModifiedAt] = SYSUTCDATETIME()
        WHERE [EntityId] = @EntityId;
    END

    SELECT @EntityId AS [EntityId];
END
GO

-- ===== dq/StoredProcedures/sp_UpsertRule.sql =====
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

-- ===== scripts/PostDeployment.sql =====
/*
  Post-deployment: seed supported rule types. Safe to re-run.
*/
MERGE [dq].[RuleType] AS t
USING (VALUES
    ('not_null',       'Row',   N'Column must not be NULL.',                                        NULL),
    ('unique',         'Row',   N'Column(s) must be unique within the load. All duplicate rows fail.', NULL),
    ('allowed_values', 'Row',   N'Column value must be in the given list. NULL passes (use not_null).', N'{"values": ["A", "B"]}'),
    ('range',          'Row',   N'Column value must be between min and max. Either bound may be left out. NULL passes.', N'{"min": 0, "max": 100, "inclusive": true}'),
    ('custom_sql',     'Row',   N'Spark SQL boolean expression that must be true for a row to pass.', N'{"expression": "OrderQty > 0 AND UnitPrice >= 0"}'),
    ('row_count',      'Table', N'Number of rows in the load must be between min and max.',          N'{"min": 1, "max": 1000000}'),
    ('freshness',      'Table', N'Newest value in the timestamp column must be at most max_age_hours old.', N'{"max_age_hours": 24}')
) AS s ([RuleTypeCode], [Scope], [Description], [ParameterExample])
ON t.[RuleTypeCode] = s.[RuleTypeCode]
WHEN MATCHED THEN UPDATE SET
    t.[Scope] = s.[Scope], t.[Description] = s.[Description], t.[ParameterExample] = s.[ParameterExample]
WHEN NOT MATCHED THEN INSERT ([RuleTypeCode], [Scope], [Description], [ParameterExample])
    VALUES (s.[RuleTypeCode], s.[Scope], s.[Description], s.[ParameterExample]);
GO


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

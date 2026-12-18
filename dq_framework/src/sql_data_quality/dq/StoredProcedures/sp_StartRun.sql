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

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

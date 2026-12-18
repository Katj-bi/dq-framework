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

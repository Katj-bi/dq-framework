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

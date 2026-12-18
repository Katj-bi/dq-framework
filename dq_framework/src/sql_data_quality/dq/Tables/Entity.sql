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

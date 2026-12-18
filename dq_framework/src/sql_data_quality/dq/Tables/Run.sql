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

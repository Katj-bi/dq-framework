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

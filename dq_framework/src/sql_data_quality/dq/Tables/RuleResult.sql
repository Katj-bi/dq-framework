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

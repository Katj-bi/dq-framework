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

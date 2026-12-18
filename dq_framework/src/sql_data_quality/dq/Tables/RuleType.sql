/*
  Lookup of supported rule types. Seeded by scripts\PostDeployment.sql.
  Scope:
    Row   - evaluated per row; failing rows can be quarantined.
    Table - evaluated once per load (row count, freshness); can only Stop or Warn.
*/
CREATE TABLE [dq].[RuleType]
(
    [RuleTypeCode]      VARCHAR(30)    NOT NULL,
    [Scope]             VARCHAR(10)    NOT NULL,
    [Description]       NVARCHAR(400)  NOT NULL,
    [ParameterExample]  NVARCHAR(400)  NULL,
    CONSTRAINT [PK_RuleType] PRIMARY KEY CLUSTERED ([RuleTypeCode]),
    CONSTRAINT [CK_RuleType_Scope] CHECK ([Scope] IN ('Row', 'Table'))
);
GO

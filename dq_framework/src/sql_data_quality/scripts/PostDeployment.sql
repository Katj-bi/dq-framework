/*
  Post-deployment: seed supported rule types. Safe to re-run.
*/
MERGE [dq].[RuleType] AS t
USING (VALUES
    ('not_null',       'Row',   N'Column must not be NULL.',                                        NULL),
    ('unique',         'Row',   N'Column(s) must be unique within the load. All duplicate rows fail.', NULL),
    ('allowed_values', 'Row',   N'Column value must be in the given list. NULL passes (use not_null).', N'{"values": ["A", "B"]}'),
    ('range',          'Row',   N'Column value must be between min and max. Either bound may be left out. NULL passes.', N'{"min": 0, "max": 100, "inclusive": true}'),
    ('custom_sql',     'Row',   N'Spark SQL boolean expression that must be true for a row to pass.', N'{"expression": "OrderQty > 0 AND UnitPrice >= 0"}'),
    ('row_count',      'Table', N'Number of rows in the load must be between min and max.',          N'{"min": 1, "max": 1000000}'),
    ('freshness',      'Table', N'Newest value in the timestamp column must be at most max_age_hours old.', N'{"max_age_hours": 24}')
) AS s ([RuleTypeCode], [Scope], [Description], [ParameterExample])
ON t.[RuleTypeCode] = s.[RuleTypeCode]
WHEN MATCHED THEN UPDATE SET
    t.[Scope] = s.[Scope], t.[Description] = s.[Description], t.[ParameterExample] = s.[ParameterExample]
WHEN NOT MATCHED THEN INSERT ([RuleTypeCode], [Scope], [Description], [ParameterExample])
    VALUES (s.[RuleTypeCode], s.[Scope], s.[Description], s.[ParameterExample]);
GO

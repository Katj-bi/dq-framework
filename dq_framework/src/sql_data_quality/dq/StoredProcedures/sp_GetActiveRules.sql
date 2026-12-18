/*
  Active rules for one entity, with the scope of each rule type.
  Table-scope rules come first so a failing Stop rule is found before row checks run.
*/
CREATE PROCEDURE [dq].[sp_GetActiveRules]
    @EntityId INT
AS
BEGIN
    SET NOCOUNT ON;

    SELECT r.[RuleId], r.[RuleName], r.[RuleTypeCode], rt.[Scope], r.[Columns], r.[Parameters], r.[Action]
    FROM [dq].[Rule] AS r
    INNER JOIN [dq].[RuleType] AS rt ON rt.[RuleTypeCode] = r.[RuleTypeCode]
    WHERE r.[EntityId] = @EntityId AND r.[IsActive] = 1
    ORDER BY CASE rt.[Scope] WHEN 'Table' THEN 0 ELSE 1 END, r.[RuleId];
END
GO

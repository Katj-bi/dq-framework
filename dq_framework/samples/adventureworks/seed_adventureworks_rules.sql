/*
  Seed data quality rules for the AdventureWorksLT sample. Generated from samples/adventureworks/aw_rules.py.
  Run in the sql_data_quality database after deploying it. Safe to re-run.
  Set @WorkspaceName to the workspace that holds lh_silver.
*/
SET NOCOUNT ON;
DECLARE @WorkspaceName NVARCHAR(200) = N'<your-workspace>';
DECLARE @EntityId INT;
DECLARE @Ids TABLE (Id INT);

-- saleslt_customer
DELETE FROM @Ids;
INSERT INTO @Ids EXEC dq.sp_UpsertEntity @WorkspaceName = @WorkspaceName, @LakehouseName = N'lh_silver', @SchemaName = N'dbo', @TableName = N'saleslt_customer', @KeyColumns = N'CustomerID', @Description = N'AdventureWorksLT customers';
SELECT @EntityId = Id FROM @Ids;
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'Customer row count', @RuleTypeCode = 'row_count', @Columns = NULL, @Parameters = N'{"min": 100}', @Action = 'Stop', @Description = N'Expect at least 100 customers; fewer means a broken extract.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'Customer freshness', @RuleTypeCode = 'freshness', @Columns = N'ModifiedDate', @Parameters = N'{"max_age_hours": 24}', @Action = 'Warn', @Description = N'Sample data is old, so this warns on purpose.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'CustomerID unique', @RuleTypeCode = 'unique', @Columns = N'CustomerID', @Parameters = NULL, @Action = 'Quarantine', @Description = N'One row per customer.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'EmailAddress not null', @RuleTypeCode = 'not_null', @Columns = N'EmailAddress', @Parameters = NULL, @Action = 'Quarantine', @Description = N'Every customer needs an email address.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'EmailAddress format', @RuleTypeCode = 'custom_sql', @Columns = N'EmailAddress', @Parameters = N'{"expression": "EmailAddress LIKE ''%_@_%''"}', @Action = 'Quarantine', @Description = N'Email address must contain @.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'Title allowed values', @RuleTypeCode = 'allowed_values', @Columns = N'Title', @Parameters = N'{"values": ["Mr.", "Ms.", "Mrs.", "Sr.", "Sra."]}', @Action = 'Warn', @Description = N'Known titles only. NULL is allowed.';

-- saleslt_product
DELETE FROM @Ids;
INSERT INTO @Ids EXEC dq.sp_UpsertEntity @WorkspaceName = @WorkspaceName, @LakehouseName = N'lh_silver', @SchemaName = N'dbo', @TableName = N'saleslt_product', @KeyColumns = N'ProductID', @Description = N'AdventureWorksLT products';
SELECT @EntityId = Id FROM @Ids;
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'ProductNumber not null', @RuleTypeCode = 'not_null', @Columns = N'ProductNumber', @Parameters = NULL, @Action = 'Stop', @Description = N'A product without a number breaks downstream joins.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'ProductNumber unique', @RuleTypeCode = 'unique', @Columns = N'ProductNumber', @Parameters = NULL, @Action = 'Quarantine', @Description = N'Product numbers must be unique.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'ListPrice not negative', @RuleTypeCode = 'range', @Columns = N'ListPrice', @Parameters = N'{"min": 0}', @Action = 'Quarantine', @Description = N'List price cannot be negative.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'Sell dates in order', @RuleTypeCode = 'custom_sql', @Columns = N'SellStartDate,SellEndDate', @Parameters = N'{"expression": "SellEndDate IS NULL OR SellEndDate >= SellStartDate"}', @Action = 'Warn', @Description = N'Sell end date should not be before sell start date.';

-- saleslt_salesorderheader
DELETE FROM @Ids;
INSERT INTO @Ids EXEC dq.sp_UpsertEntity @WorkspaceName = @WorkspaceName, @LakehouseName = N'lh_silver', @SchemaName = N'dbo', @TableName = N'saleslt_salesorderheader', @KeyColumns = N'SalesOrderID', @Description = N'AdventureWorksLT sales order headers';
SELECT @EntityId = Id FROM @Ids;
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'Order header row count', @RuleTypeCode = 'row_count', @Columns = NULL, @Parameters = N'{"min": 1}', @Action = 'Stop', @Description = N'An empty order extract must not overwrite Silver.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'Order status valid', @RuleTypeCode = 'allowed_values', @Columns = N'Status', @Parameters = N'{"values": [1, 2, 3, 4, 5, 6]}', @Action = 'Stop', @Description = N'Unknown order status codes stop the load.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'SalesOrderID unique', @RuleTypeCode = 'unique', @Columns = N'SalesOrderID', @Parameters = NULL, @Action = 'Quarantine', @Description = N'One row per order.';

-- saleslt_salesorderdetail
DELETE FROM @Ids;
INSERT INTO @Ids EXEC dq.sp_UpsertEntity @WorkspaceName = @WorkspaceName, @LakehouseName = N'lh_silver', @SchemaName = N'dbo', @TableName = N'saleslt_salesorderdetail', @KeyColumns = N'SalesOrderDetailID', @Description = N'AdventureWorksLT sales order lines';
SELECT @EntityId = Id FROM @Ids;
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'ProductID not null', @RuleTypeCode = 'not_null', @Columns = N'ProductID', @Parameters = NULL, @Action = 'Stop', @Description = N'Every order line needs a product.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'SalesOrderDetailID unique', @RuleTypeCode = 'unique', @Columns = N'SalesOrderDetailID', @Parameters = NULL, @Action = 'Quarantine', @Description = N'One row per order line.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'OrderQty at least 1', @RuleTypeCode = 'range', @Columns = N'OrderQty', @Parameters = N'{"min": 1}', @Action = 'Quarantine', @Description = N'Order quantity must be positive.';
INSERT INTO @Ids EXEC dq.sp_UpsertRule @EntityId = @EntityId, @RuleName = N'Discount between 0 and 1', @RuleTypeCode = 'range', @Columns = N'UnitPriceDiscount', @Parameters = N'{"min": 0, "max": 1}', @Action = 'Warn', @Description = N'Discount is a fraction between 0 and 1.';

SELECT e.TableName, r.RuleName, r.RuleTypeCode, r.Action
FROM dq.Rule r JOIN dq.Entity e ON e.EntityId = r.EntityId
WHERE e.LakehouseName = N'lh_silver' AND e.TableName LIKE N'saleslt[_]%'
ORDER BY e.TableName, r.RuleId;

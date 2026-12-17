
-- Create GOLD schema
IF NOT EXISTS (
    SELECT 1
    FROM sys.schemas
    WHERE name = 'gold'
)
BEGIN
    EXEC('CREATE SCHEMA gold');
END;
GO

------------------------
-- CREATE VIEW CALENDAR
------------------------
CREATE OR ALTER VIEW gold.calendar
AS
SELECT *
FROM OPENROWSET(
    BULK 'https://awstoragedatalakeproject.blob.core.windows.net/silver/AdventureWorks_Calendar/',
    FORMAT = 'PARQUET'
) AS query1;
GO

------------------------
-- CREATE VIEW CUSTOMERS
------------------------
CREATE OR ALTER VIEW gold.customers
AS
SELECT *
FROM OPENROWSET(
    BULK 'https://awstoragedatalakeproject.blob.core.windows.net/silver/AdventureWorks_Customers/',
    FORMAT = 'PARQUET'
) AS query1;
GO

------------------------
-- CREATE VIEW PRODUCTS
------------------------
CREATE OR ALTER VIEW gold.products
AS
SELECT *
FROM OPENROWSET(
    BULK 'https://awstoragedatalakeproject.blob.core.windows.net/silver/AdventureWorks_Products/',
    FORMAT = 'PARQUET'
) AS query1;
GO

------------------------
-- CREATE VIEW RETURNS
------------------------
CREATE OR ALTER VIEW gold.returns
AS
SELECT *
FROM OPENROWSET(
    BULK 'https://awstoragedatalakeproject.blob.core.windows.net/silver/AdventureWorks_Returns/',
    FORMAT = 'PARQUET'
) AS query1;
GO

------------------------
-- CREATE VIEW SALES
------------------------
CREATE OR ALTER VIEW gold.sales
AS
SELECT *
FROM OPENROWSET(
    BULK 'https://awstoragedatalakeproject.blob.core.windows.net/silver/AdventureWorks_Sales/',
    FORMAT = 'PARQUET'
) AS query1;
GO

------------------------
-- CREATE VIEW SUBCATEGORIES
------------------------
CREATE OR ALTER VIEW gold.subcat
AS
SELECT *
FROM OPENROWSET(
    BULK 'https://awstoragedatalakeproject.blob.core.windows.net/silver/Product_Subcategories/',
    FORMAT = 'PARQUET'
) AS query1;
GO

------------------------
-- CREATE VIEW TERRITORIES
------------------------
CREATE OR ALTER VIEW gold.territories
AS
SELECT *
FROM OPENROWSET(
    BULK 'https://awstoragedatalakeproject.blob.core.windows.net/silver/AdventureWorks_Territories/',
    FORMAT = 'PARQUET'
) AS query1;
GO

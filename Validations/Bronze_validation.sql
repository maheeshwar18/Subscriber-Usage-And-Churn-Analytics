SELECT 'bronze_plans' AS table_name, COUNT(*) AS total_rows
FROM telecom.default.bronze_plans

UNION ALL

SELECT 'bronze_subscribers', COUNT(*)
FROM telecom.default.bronze_subscribers

UNION ALL

SELECT 'bronze_usage', COUNT(*)
FROM telecom.default.bronze_usage

UNION ALL

SELECT 'bronze_tickets', COUNT(*)
FROM telecom.default.bronze_tickets;

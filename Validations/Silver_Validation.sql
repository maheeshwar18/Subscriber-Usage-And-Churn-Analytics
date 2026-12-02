-- Valid Rows Count

SELECT 'silver_plans' AS table_name, COUNT(*) AS total_records
FROM telecom.default.silver_plans

UNION ALL

SELECT 'silver_subscribers', COUNT(*)
FROM telecom.default.silver_subscribers

UNION ALL

SELECT 'silver_usage', COUNT(*)
FROM telecom.default.silver_usage

UNION ALL

SELECT 'silver_tickets', COUNT(*)
FROM telecom.default.silver_tickets;

-- Rejected Record Count

SELECT 'silver_plans_rejected' AS table_name, COUNT(*) AS rejected_records
FROM telecom.default.silver_plans_rejected

UNION ALL

SELECT 'silver_subscribers_rejected', COUNT(*)
FROM telecom.default.silver_subscribers_rejected

UNION ALL

SELECT 'silver_usage_rejected', COUNT(*)
FROM telecom.default.silver_usage_rejected

UNION ALL

SELECT 'silver_tickets_rejected', COUNT(*)
FROM telecom.default.silver_tickets_rejected;

-- Review Rejected Records

SELECT *
FROM telecom.default.silver_plans_rejected;

SELECT *
FROM telecom.default.silver_subscribers_rejected;

SELECT *
FROM telecom.default.silver_usage_rejected;

SELECT *
FROM telecom.default.silver_tickets_rejected;

-- Analyse Rejected Reasons

SELECT
    reason,
    COUNT(*) AS total_records
FROM telecom.default.silver_subscribers_rejected
LATERAL VIEW EXPLODE(
    SPLIT(validation_reason, ';')
) AS reason
GROUP BY reason
ORDER BY total_records DESC;


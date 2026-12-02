
SELECT
    'plans' AS source,
    (SELECT COUNT(*) FROM telecom.default.bronze_plans) AS bronze_records,
    (SELECT COUNT(*) FROM telecom.default.silver_plans) AS valid_records,
    (SELECT COUNT(*) FROM telecom.default.silver_plans_rejected) AS rejected_records,
    (SELECT COUNT(*) FROM telecom.default.bronze_plans) -
    (SELECT COUNT(*) FROM telecom.default.silver_plans) -
    (SELECT COUNT(*) FROM telecom.default.silver_plans_rejected) AS difference

UNION ALL

SELECT
    'subscribers',
    (SELECT COUNT(*) FROM telecom.default.bronze_subscribers),
    (SELECT COUNT(*) FROM telecom.default.silver_subscribers),
    (SELECT COUNT(*) FROM telecom.default.silver_subscribers_rejected),
    (SELECT COUNT(*) FROM telecom.default.bronze_subscribers) -
    (SELECT COUNT(*) FROM telecom.default.silver_subscribers) -
    (SELECT COUNT(*) FROM telecom.default.silver_subscribers_rejected)

UNION ALL

SELECT
    'usage',
    (SELECT COUNT(*) FROM telecom.default.bronze_usage),
    (SELECT COUNT(*) FROM telecom.default.silver_usage),
    (SELECT COUNT(*) FROM telecom.default.silver_usage_rejected),
    (SELECT COUNT(*) FROM telecom.default.bronze_usage) -
    (SELECT COUNT(*) FROM telecom.default.silver_usage) -
    (SELECT COUNT(*) FROM telecom.default.silver_usage_rejected)

UNION ALL

SELECT
    'tickets',
    (SELECT COUNT(*) FROM telecom.default.bronze_tickets),
    (SELECT COUNT(*) FROM telecom.default.silver_tickets),
    (SELECT COUNT(*) FROM telecom.default.silver_tickets_rejected),
    (SELECT COUNT(*) FROM telecom.default.bronze_tickets) -
    (SELECT COUNT(*) FROM telecom.default.silver_tickets) -
    (SELECT COUNT(*) FROM telecom.default.silver_tickets_rejected);


SELECT * FROM telecom.default.gold_churn_summary;

SELECT * FROM telecom.default.gold_usage_summary;

SELECT * FROM telecom.default.gold_ticket_summary;

SELECT * FROM telecom.default.gold_churn_drivers;


SELECT
    (SELECT COUNT(*) FROM telecom.default.silver_subscribers)
        AS silver_subscribers,

    (SELECT SUM(total_subscribers) FROM telecom.default.gold_churn_summary)
        AS churn_summary_subscribers,

    (SELECT SUM(total_subscribers) FROM telecom.default.gold_churn_drivers)
        AS churn_drivers_subscribers;


SELECT
    (SELECT COUNT(*)
     FROM telecom.default.silver_subscribers
     WHERE subscriber_status = 'CHURNED')
        AS silver_churned,

    (SELECT SUM(churned_subscribers)
     FROM telecom.default.gold_churn_summary)
        AS gold_summary_churned,

    (SELECT SUM(churned_subscribers)
     FROM telecom.default.gold_churn_drivers)
        AS gold_drivers_churned;


SELECT
    (SELECT COUNT(*) FROM telecom.default.silver_usage)
        AS silver_usage_records,

    (SELECT SUM(usage_subscribers) FROM telecom.default.gold_usage_summary)
        AS gold_usage_subscribers,

    (SELECT SUM(total_revenue) FROM telecom.default.gold_usage_summary)
        AS gold_total_revenue;


SELECT
    (SELECT COUNT(*) FROM telecom.default.silver_tickets)
        AS silver_tickets,

    (SELECT SUM(total_tickets) FROM telecom.default.gold_ticket_summary)
        AS gold_tickets;

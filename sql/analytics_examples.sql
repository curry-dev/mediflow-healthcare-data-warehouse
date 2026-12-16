-- Assumes default database MEDIFLOW and target schema RAW.
SELECT month, SUM(total_paid) AS paid_total
FROM MEDIFLOW.RAW_MARTS.MART_COST_OF_CARE GROUP BY month ORDER BY month;
SELECT specialty, SUM(claim_count) AS claims
FROM MEDIFLOW.RAW_MARTS.MART_PROVIDER_UTILIZATION GROUP BY specialty;
SELECT COUNT(*) AS rows, COUNT(DISTINCT claim_id) AS unique_claims,
       SUM(paid_amount) AS paid_total FROM MEDIFLOW.RAW.CLAIMS;

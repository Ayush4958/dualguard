-- Initialize isolated database for the naive dual-write baseline so naive
-- experiments never pollute resilient order/shipment audit counts.
SELECT 'CREATE DATABASE dualguard_naive'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dualguard_naive')\gexec

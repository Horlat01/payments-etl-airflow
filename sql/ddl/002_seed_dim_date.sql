-- Populate the calendar dimension (2025-2027). Idempotent.
INSERT INTO core.dim_date
SELECT d::date,
       EXTRACT(YEAR FROM d)::int,
       EXTRACT(MONTH FROM d)::int,
       TO_CHAR(d, 'Mon'),
       EXTRACT(ISODOW FROM d)::int,
       TO_CHAR(d, 'Dy'),
       EXTRACT(ISODOW FROM d) IN (6, 7),
       EXTRACT(DAY FROM d) >= 25
FROM generate_series('2025-01-01'::date, '2027-12-31'::date, interval '1 day') AS g(d)
ON CONFLICT (date_key) DO NOTHING;

{% if target.type == 'snowflake' %}
WITH date_spine AS (
    SELECT DATEADD(day, SEQ4(), DATE '2016-01-01') AS date_day
    FROM TABLE(GENERATOR(ROWCOUNT => 1461))
)
SELECT
    date_day AS date_key,
    YEAR(date_day) AS year,
    QUARTER(date_day) AS quarter,
    MONTH(date_day) AS month,
    TO_CHAR(date_day, 'YYYY-MM') AS year_month,
    DAY(date_day) AS day_of_month,
    DAYOFWEEKISO(date_day) AS day_of_week,
    DAYNAME(date_day) AS day_name,
    (DAYOFWEEKISO(date_day) IN (6, 7)) AS is_weekend
FROM date_spine
{% else %}
WITH date_spine AS (
    SELECT UNNEST(generate_series(DATE '2016-01-01', DATE '2019-12-31', INTERVAL 1 DAY))::DATE AS date_day
)
SELECT
    date_day AS date_key,
    EXTRACT(YEAR FROM date_day)::INT AS year,
    EXTRACT(QUARTER FROM date_day)::INT AS quarter,
    EXTRACT(MONTH FROM date_day)::INT AS month,
    STRFTIME(date_day, '%Y-%m') AS year_month,
    EXTRACT(DAY FROM date_day)::INT AS day_of_month,
    EXTRACT(ISODOW FROM date_day)::INT AS day_of_week,
    STRFTIME(date_day, '%A') AS day_name,
    (EXTRACT(ISODOW FROM date_day) IN (6, 7)) AS is_weekend
FROM date_spine
{% endif %}

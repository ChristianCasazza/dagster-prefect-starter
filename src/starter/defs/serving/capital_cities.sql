-- One row per followed country with its capital's coordinates.
-- `countries` and `cities` are views over the clean Parquet files.
SELECT
    c.iso3,
    c.country_name,
    c.continent,
    c.capital,
    ci.latitude,
    ci.longitude,
    CASE WHEN ci.latitude >= 0 THEN 'north' WHEN ci.latitude < 0 THEN 'south' END AS hemisphere
FROM countries AS c
LEFT JOIN cities AS ci
    ON ci.iso3 = c.iso3 AND ci.is_capital
ORDER BY c.iso3

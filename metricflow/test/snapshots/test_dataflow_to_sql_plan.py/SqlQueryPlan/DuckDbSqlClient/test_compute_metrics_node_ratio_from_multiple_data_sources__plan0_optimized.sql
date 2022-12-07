-- Join Aggregated Measures with Standard Outputs
-- Compute Metrics via Expressions
SELECT
  subq_27.ds AS ds
  , subq_27.listing__country_latest AS listing__country_latest
  , CAST(subq_27.bookings AS DOUBLE) / CAST(NULLIF(subq_36.views, 0) AS DOUBLE) AS bookings_per_view
FROM (
  -- Join Standard Outputs
  -- Pass Only Elements:
  --   ['bookings', 'listing__country_latest', 'ds']
  -- Aggregate Measures
  SELECT
    subq_21.ds AS ds
    , listings_latest_src_10004.country AS listing__country_latest
    , SUM(subq_21.bookings) AS bookings
  FROM (
    -- Read Elements From Data Source 'bookings_source'
    -- Metric Time Dimension 'ds'
    -- Pass Only Elements:
    --   ['bookings', 'ds', 'listing']
    SELECT
      ds
      , listing_id AS listing
      , 1 AS bookings
    FROM (
      -- User Defined SQL Query
      SELECT * FROM ***************************.fct_bookings
    ) bookings_source_src_10001
  ) subq_21
  LEFT OUTER JOIN
    ***************************.dim_listings_latest listings_latest_src_10004
  ON
    subq_21.listing = listings_latest_src_10004.listing_id
  GROUP BY
    subq_21.ds
    , listings_latest_src_10004.country
) subq_27
INNER JOIN (
  -- Join Standard Outputs
  -- Pass Only Elements:
  --   ['views', 'listing__country_latest', 'ds']
  -- Aggregate Measures
  SELECT
    subq_30.ds AS ds
    , listings_latest_src_10004.country AS listing__country_latest
    , SUM(subq_30.views) AS views
  FROM (
    -- Read Elements From Data Source 'views_source'
    -- Metric Time Dimension 'ds'
    -- Pass Only Elements:
    --   ['views', 'ds', 'listing']
    SELECT
      ds
      , listing_id AS listing
      , 1 AS views
    FROM (
      -- User Defined SQL Query
      SELECT user_id, listing_id, ds, ds_partitioned FROM ***************************.fct_views
    ) views_source_src_10009
  ) subq_30
  LEFT OUTER JOIN
    ***************************.dim_listings_latest listings_latest_src_10004
  ON
    subq_30.listing = listings_latest_src_10004.listing_id
  GROUP BY
    subq_30.ds
    , listings_latest_src_10004.country
) subq_36
ON
  (
    (
      subq_27.ds = subq_36.ds
    ) OR (
      (subq_27.ds IS NULL) AND (subq_36.ds IS NULL)
    )
  ) AND (
    (
      subq_27.listing__country_latest = subq_36.listing__country_latest
    ) OR (
      (
        subq_27.listing__country_latest IS NULL
      ) AND (
        subq_36.listing__country_latest IS NULL
      )
    )
  )

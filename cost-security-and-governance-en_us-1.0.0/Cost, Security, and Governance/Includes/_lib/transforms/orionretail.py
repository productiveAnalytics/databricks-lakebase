"""
OrionRetail scenario transforms.

OrionRetail is the fictional retail company every Lakebase course uses as
its shared scenario. The transforms below re-shape `samples.tpch.*` tables
into the OrionRetail schema with predictable IDs, retail-scaled prices,
and clean column names.

Base layer (used by every course):
  - orionretail_orders
  - orionretail_customers
  - orionretail_order_items
  - orionretail_products

Per-course layers (used by the courses that teach those Lakebase features):
  - orionretail_customer_addresses        (LB-205 — PostGIS)
  - orionretail_order_events_partitioned  (LB-205 — pg_partman)
  - orionretail_product_descriptions      (LB-205 — pgvector source text, LB-503 RAG)
  - orionretail_agent_memory              (LB-502 — agent thread/turn/message)
  - orionretail_customer_reviews          (LB-503 — RAG over user-generated text)

Why re-index? `samples.tpch.orders.o_orderkey` is sparse (1..40000 in the
first 10k rows). Re-indexing with ROW_NUMBER() gives contiguous IDs that
Verify-callouts and lab questions can reliably target.

Why scale? TPC-H represents wholesale orders with $10k-$200k+ totals. A
0.01 multiplier brings prices into a recognizable retail range.

Why rename? `o_orderkey` reads academic. `order_id` reads like a real app.

Determinism: all per-row text/numeric variation comes from `hash(id)`
modulo a small table, so re-runs across cohorts produce identical data.
"""
from pyspark.sql import SparkSession, DataFrame

spark = SparkSession.builder.getOrCreate()


# ---------------------------------------------------------------------------
# Base layer — used by every Lakebase course
# ---------------------------------------------------------------------------

def orionretail_orders(samples_table: str, row_count: int = None) -> DataFrame:
    """Re-index samples.tpch.orders into OrionRetail's orders shape.

    Columns:
      - order_id          BIGINT      (1..row_count, dense)
      - customer_id       BIGINT      ((order_id - 1) % 500, dense)
      - order_total_usd   DECIMAL(10,2)   (o_totalprice * 0.01, retail-scaled)
      - status            STRING      (cycles 'placed' / 'paid' / 'shipped' / 'delivered')
      - order_date        DATE        (from o_orderdate)

    Default row_count: 10,000. This gives 500 customers with 20 orders each,
    which most LB-* lectures + labs rely on (lab math: 10,000 / 500 = ~20).
    """
    if row_count is None:
        row_count = 10000

    sql = f"""
    WITH bounded AS (
      SELECT * FROM {samples_table} ORDER BY o_orderkey LIMIT {row_count}
    ),
    numbered AS (
      SELECT
        ROW_NUMBER() OVER (ORDER BY o_orderkey) AS order_id,
        o_totalprice,
        o_orderdate
      FROM bounded
    )
    SELECT
      order_id,
      ((order_id - 1) % 500) AS customer_id,
      CAST(o_totalprice * 0.01 AS DECIMAL(10,2)) AS order_total_usd,
      CASE (order_id - 1) % 4
        WHEN 0 THEN 'placed'
        WHEN 1 THEN 'paid'
        WHEN 2 THEN 'shipped'
        WHEN 3 THEN 'delivered'
      END AS status,
      o_orderdate AS order_date
    FROM numbered
    """
    return spark.sql(sql)


def orionretail_customers(samples_table: str, row_count: int = None) -> DataFrame:
    """Re-index samples.tpch.customer into OrionRetail's customers shape.

    Columns:
      - customer_id       BIGINT      (0..row_count-1, dense, matches orders FK)
      - customer_name     STRING      (from c_name)
      - customer_email    STRING      (derived: name -> @orionretail.example.com)
      - customer_segment  STRING      (from c_mktsegment)

    Default row_count: 500 (matches the FK shape produced by orionretail_orders).
    """
    if row_count is None:
        row_count = 500

    sql = f"""
    SELECT
      ROW_NUMBER() OVER (ORDER BY c_custkey) - 1 AS customer_id,
      c_name AS customer_name,
      CONCAT(LOWER(REPLACE(c_name, ' ', '')), '@orionretail.example.com') AS customer_email,
      c_mktsegment AS customer_segment
    FROM (SELECT * FROM {samples_table} ORDER BY c_custkey LIMIT {row_count})
    """
    return spark.sql(sql)


def orionretail_order_items(samples_table: str, row_count: int = None) -> DataFrame:
    """Re-index samples.tpch.lineitem into OrionRetail's order_items shape.

    Columns:
      - order_id           BIGINT      (FK to orders.order_id)
      - line_number        INT
      - product_id         BIGINT      (FK to products.product_id)
      - quantity           INT
      - unit_price_usd     DECIMAL(10,2)
      - extended_price_usd DECIMAL(10,2)

    Default row_count: 30,000 (matches ~3 lines per order for 10,000 orders).
    """
    if row_count is None:
        row_count = 30000

    sql = f"""
    SELECT
      l_orderkey AS order_id,
      l_linenumber AS line_number,
      l_partkey AS product_id,
      CAST(l_quantity AS INT) AS quantity,
      CAST(l_extendedprice * 0.01 / l_quantity AS DECIMAL(10,2)) AS unit_price_usd,
      CAST(l_extendedprice * 0.01 AS DECIMAL(10,2)) AS extended_price_usd
    FROM (SELECT * FROM {samples_table} ORDER BY l_orderkey, l_linenumber LIMIT {row_count})
    """
    return spark.sql(sql)


def orionretail_products(samples_table: str, row_count: int = None) -> DataFrame:
    """Re-index samples.tpch.part into OrionRetail's products shape.

    Columns:
      - product_id        BIGINT
      - product_name      STRING
      - product_category  STRING      (from p_type)
      - brand             STRING      (from p_brand)
      - retail_price_usd  DECIMAL(10,2)

    Default row_count: 1,000.
    """
    if row_count is None:
        row_count = 1000

    sql = f"""
    SELECT
      p_partkey AS product_id,
      p_name AS product_name,
      p_type AS product_category,
      p_brand AS brand,
      CAST(p_retailprice * 0.5 AS DECIMAL(10,2)) AS retail_price_usd
    FROM (SELECT * FROM {samples_table} ORDER BY p_partkey LIMIT {row_count})
    """
    return spark.sql(sql)


# ---------------------------------------------------------------------------
# LB-205 layers — PostGIS + pg_partman + pgvector text source
# ---------------------------------------------------------------------------

def orionretail_customer_addresses(samples_table: str = None, row_count: int = None) -> DataFrame:
    """Per-customer address with lat/lon for the LB-205 PostGIS demo.

    samples_table is accepted for orchestrator-call compatibility but ignored;
    addresses are derived deterministically from customer_id.

    Columns:
      - customer_id   BIGINT      (FK to customers.customer_id)
      - address_line  STRING
      - city          STRING      (cycles 5 US cities)
      - state         STRING      (matches city)
      - postal_code   STRING      (deterministic 5-digit)
      - country       STRING      ('USA')
      - latitude      DOUBLE      (city centroid + small jitter)
      - longitude     DOUBLE      (city centroid + small jitter)

    The lesson constructs the PostGIS geography column from lat/lon, typically
    via a generated column:
      ALTER TABLE customer_addresses ADD COLUMN geog geography(POINT, 4326)
        GENERATED ALWAYS AS (ST_SetSRID(ST_MakePoint(longitude, latitude), 4326)::geography) STORED;
    """
    if row_count is None:
        row_count = 500

    sql = f"""
    WITH ids AS (
      SELECT EXPLODE(SEQUENCE(0, {row_count - 1})) AS customer_id
    ),
    indexed AS (
      SELECT customer_id, CAST(hash(customer_id) AS BIGINT) AS h
      FROM ids
    )
    SELECT
      customer_id,
      CONCAT(CAST(ABS(h) % 9999 + 1 AS INT), ' ',
        ELT(CAST(ABS(h / 7) % 5 AS INT) + 1, 'Main St', 'Oak Ave', 'Pine Rd', 'Cedar Blvd', 'Elm Way')
      ) AS address_line,
      ELT(CAST(ABS(h) % 5 AS INT) + 1, 'Seattle',  'Portland', 'San Francisco', 'Denver',  'Austin') AS city,
      ELT(CAST(ABS(h) % 5 AS INT) + 1, 'WA',       'OR',       'CA',            'CO',      'TX'    ) AS state,
      LPAD(CAST(ABS(h) % 89999 + 10000 AS STRING), 5, '0') AS postal_code,
      'USA' AS country,
      CAST(ELT(CAST(ABS(h) % 5 AS INT) + 1, 47.6062, 45.5152, 37.7749, 39.7392, 30.2672)
           + ((ABS(h) % 1000) / 10000.0 - 0.05) AS DOUBLE) AS latitude,
      CAST(ELT(CAST(ABS(h) % 5 AS INT) + 1, -122.3321, -122.6784, -122.4194, -104.9903, -97.7431)
           + ((ABS(h / 13) % 1000) / 10000.0 - 0.05) AS DOUBLE) AS longitude
    FROM indexed
    """
    return spark.sql(sql)


def orionretail_order_events_partitioned(samples_table: str, row_count: int = None) -> DataFrame:
    """Per-order lifecycle events for the LB-205 pg_partman partitioning demo.

    Each order in the base orders table produces four lifecycle events
    (placed -> paid -> shipped -> delivered) spread across consecutive days.
    Spark derives them from samples.tpch.orders so timestamps match the
    `orionretail_orders` seed.

    Columns:
      - event_id         BIGINT       (1..row_count*4, dense)
      - order_id         BIGINT       (FK to orders.order_id)
      - event_type       STRING       (one of placed | paid | shipped | delivered)
      - event_ts         TIMESTAMP    (order_date + event_offset days)
      - partition_month  DATE         (truncated to first of event_ts month)

    Default row_count: 10,000 orders -> 40,000 events.
    The lesson uses pg_partman to partition by partition_month.
    """
    if row_count is None:
        row_count = 10000

    sql = f"""
    WITH base_orders AS (
      SELECT
        ROW_NUMBER() OVER (ORDER BY o_orderkey) AS order_id,
        o_orderdate AS order_date
      FROM (SELECT * FROM {samples_table} ORDER BY o_orderkey LIMIT {row_count})
    ),
    events AS (
      SELECT order_id, order_date, event_offset, event_type
      FROM base_orders
      LATERAL VIEW EXPLODE(ARRAY(
        STRUCT(0 AS event_offset, 'placed'    AS event_type),
        STRUCT(1 AS event_offset, 'paid'      AS event_type),
        STRUCT(3 AS event_offset, 'shipped'   AS event_type),
        STRUCT(7 AS event_offset, 'delivered' AS event_type)
      )) AS e AS event_offset, event_type
    )
    SELECT
      ROW_NUMBER() OVER (ORDER BY order_id, event_offset) AS event_id,
      order_id,
      event_type,
      CAST(order_date + INTERVAL CAST(event_offset AS INT) DAYS AS TIMESTAMP) AS event_ts,
      DATE_TRUNC('MONTH', order_date + INTERVAL CAST(event_offset AS INT) DAYS) AS partition_month
    FROM events
    """
    return spark.sql(sql)


def orionretail_product_descriptions(samples_table: str, row_count: int = None) -> DataFrame:
    """Long-form product description text. Used by:
      - LB-205 as the source for pgvector embeddings
      - LB-503 as the RAG corpus

    samples_table should be samples.tpch.part. Descriptions are templated from
    product_name + brand + category so they read coherently while staying
    fully deterministic.

    Columns:
      - product_id        BIGINT      (FK to products.product_id)
      - description       STRING      (~120-180 chars, templated)
      - brand_voice_tone  STRING      (one of premium | playful | technical | minimal)

    Default row_count: 1,000.
    """
    if row_count is None:
        row_count = 1000

    sql = f"""
    WITH base AS (
      SELECT
        p_partkey   AS product_id,
        p_name      AS product_name,
        p_type      AS product_category,
        p_brand     AS brand,
        CAST(hash(p_partkey) AS BIGINT) AS h
      FROM (SELECT * FROM {samples_table} ORDER BY p_partkey LIMIT {row_count})
    )
    SELECT
      product_id,
      CONCAT(
        ELT(CAST(ABS(h) % 4 AS INT) + 1,
          'Designed for everyday use, ',
          'Engineered for durability, ',
          'A best-seller from ',
          'Customer-favorite '
        ),
        product_name, ' from ', brand,
        ELT(CAST(ABS(h / 5) % 3 AS INT) + 1,
          ' offers reliable performance in the ',
          ' brings premium quality to the ',
          ' delivers thoughtful design in the '
        ),
        product_category,
        ELT(CAST(ABS(h / 11) % 3 AS INT) + 1,
          ' category. Trusted by thousands of OrionRetail customers.',
          ' line. A staple in the OrionRetail catalog.',
          ' segment. Backed by the OrionRetail satisfaction guarantee.'
        )
      ) AS description,
      ELT(CAST(ABS(h) % 4 AS INT) + 1, 'premium', 'playful', 'technical', 'minimal') AS brand_voice_tone
    FROM base
    """
    return spark.sql(sql)


# ---------------------------------------------------------------------------
# LB-502 layer — agent thread / turn / message
# ---------------------------------------------------------------------------

def orionretail_agent_memory(samples_table: str = None, row_count: int = None) -> DataFrame:
    """Customer-service-agent conversation history for the LB-502 demo.

    Each thread is a conversation with one OrionRetail customer about an order.
    Threads have 4 turns alternating user/assistant. Message text is templated.

    samples_table is accepted for orchestrator-call compatibility but ignored.

    Columns:
      - thread_id       BIGINT      (1..thread_count, dense)
      - customer_id     BIGINT      (FK to customers.customer_id)
      - turn_number     INT         (1..4 within thread)
      - message_role    STRING      ('user' on odd turns, 'assistant' on even)
      - message_text    STRING      (templated, scenario-aware)
      - ts              TIMESTAMP   (thread_id timestamp + turn_offset minutes)

    Default row_count: 50 threads -> 200 message rows.
    """
    if row_count is None:
        row_count = 50

    sql = f"""
    WITH threads AS (
      SELECT EXPLODE(SEQUENCE(1, {row_count})) AS thread_id
    ),
    expanded AS (
      SELECT
        thread_id,
        (thread_id - 1) % 500             AS customer_id,
        CAST(hash(thread_id) AS BIGINT)   AS h,
        turn_number
      FROM threads
      LATERAL VIEW EXPLODE(SEQUENCE(1, 4)) t AS turn_number
    )
    SELECT
      thread_id,
      customer_id,
      turn_number,
      CASE WHEN turn_number % 2 = 1 THEN 'user' ELSE 'assistant' END AS message_role,
      CASE WHEN turn_number % 2 = 1 THEN
        ELT(CAST(ABS(h) % 4 AS INT) + 1,
          CONCAT('Where is my order? It says shipped but I have not received it.'),
          CONCAT('I need to update the shipping address on a recent order.'),
          CONCAT('The product arrived damaged. How do I start a return?'),
          CONCAT('Can you tell me the status of my most recent OrionRetail order?')
        )
      ELSE
        ELT(CAST(ABS(h / 7) % 4 AS INT) + 1,
          CONCAT('Let me check your most recent order. I see it shipped on the expected date and should arrive within 48 hours.'),
          CONCAT('I can update the shipping address as long as the order has not yet shipped. Can you share the order ID?'),
          CONCAT('I am sorry to hear that. I have started a return for you and emailed a prepaid shipping label.'),
          CONCAT('Your most recent OrionRetail order is in transit. The carrier estimates delivery in two business days.')
        )
      END AS message_text,
      CAST(TIMESTAMP'2026-01-01 09:00:00' + INTERVAL CAST(thread_id * 60 AS INT) MINUTES
           + INTERVAL CAST(turn_number AS INT) MINUTES AS TIMESTAMP) AS ts
    FROM expanded
    """
    return spark.sql(sql)


# ---------------------------------------------------------------------------
# LB-503 layer — user-generated review text for RAG
# ---------------------------------------------------------------------------

def orionretail_customer_reviews(samples_table: str = None, row_count: int = None) -> DataFrame:
    """Customer reviews for the LB-503 RAG demo.

    Reviews tie a customer to a product with a rating and short text body.
    Text is templated by rating bucket so 5-star reviews read positive and
    1-star reviews read negative — useful for RAG-with-filter demos.

    samples_table is accepted for orchestrator-call compatibility but ignored.

    Columns:
      - review_id     BIGINT      (1..row_count, dense)
      - product_id    BIGINT      (FK to products.product_id, in 1..1000)
      - customer_id   BIGINT      (FK to customers.customer_id, in 0..499)
      - rating        INT         (1..5)
      - review_text   STRING      (templated by rating)
      - review_ts     TIMESTAMP

    Default row_count: 2,000.
    """
    if row_count is None:
        row_count = 2000

    sql = f"""
    WITH ids AS (
      SELECT EXPLODE(SEQUENCE(1, {row_count})) AS review_id
    ),
    expanded AS (
      SELECT
        review_id,
        CAST(hash(review_id) AS BIGINT) AS h
      FROM ids
    )
    SELECT
      review_id,
      ((ABS(h) % 1000) + 1)        AS product_id,
      (ABS(h / 5) % 500)           AS customer_id,
      CAST((ABS(h) % 5) + 1 AS INT) AS rating,
      ELT(CAST(ABS(h) % 5 AS INT) + 1,
        'Quality felt below expectations and shipping took longer than promised. Not what I hoped for from OrionRetail.',
        'Decent for the price but the finish chipped after a few weeks of normal use.',
        'Works as described. Fair value, would consider buying again if it goes on sale.',
        'Genuinely impressed with the build quality. Lives up to the OrionRetail reputation.',
        'Exceeded expectations on every front. Fast shipping, premium feel, would buy again in a heartbeat.'
      ) AS review_text,
      CAST(TIMESTAMP'2026-01-01 00:00:00' + INTERVAL CAST(review_id * 600 AS INT) SECONDS AS TIMESTAMP) AS review_ts
    FROM expanded
    """
    return spark.sql(sql)

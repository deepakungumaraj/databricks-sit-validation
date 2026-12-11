-- PLACEHOLDER: replace with the real query that feeds table_03 (used by generate.py)
SELECT l.order_id, l.line_no, l.qty, l.price, GREATEST(l.modified_ts, o.modified_ts) AS modified_ts
  FROM my_catalog.bronze.order_line l
  JOIN my_catalog.bronze.orders o ON o.order_id = l.order_id;

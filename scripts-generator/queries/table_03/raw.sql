-- PLACEHOLDER: replace with the real raw-layer query for table_03 (used by generate_compare.py)
SELECT l.order_id, l.line_no, l.qty, l.price
  FROM my_catalog.raw.order_line l
  JOIN my_catalog.raw.orders o ON o.order_id = l.order_id;

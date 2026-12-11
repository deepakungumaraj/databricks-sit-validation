-- PLACEHOLDER: replace with the real stage-layer query for table_03 (used by generate_compare.py)
SELECT l.order_id, l.line_no, l.qty, l.price
  FROM my_catalog.stage.order_line l
  JOIN my_catalog.stage.orders o ON o.order_id = l.order_id;

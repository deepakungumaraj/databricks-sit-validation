-- PLACEHOLDER: replace with the real cnfz-layer query for table_03 (used by generate_compare.py)
SELECT l.order_id, l.line_no, l.qty, l.price
  FROM my_catalog.cnfz.order_line l
  JOIN my_catalog.cnfz.orders o ON o.order_id = l.order_id;

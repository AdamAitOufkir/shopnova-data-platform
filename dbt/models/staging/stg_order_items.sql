select *
from read_parquet('{{ var("input_dir") }}/order_items/*.parquet')

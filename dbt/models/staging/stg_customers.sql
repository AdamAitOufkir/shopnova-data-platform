select *
from read_parquet('{{ var("input_dir") }}/customers/*.parquet')

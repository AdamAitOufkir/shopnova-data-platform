select *
from read_parquet('{{ var("input_dir") }}/orders/*.parquet')

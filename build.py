import numpy as np, pyarrow as pa, pyarrow.parquet as pq
from pathlib import Path
rng=np.random.default_rng(17)
def write(path,**cols):
    t=pa.table(cols)
    pq.write_table(t,'data/'+path+'.parquet',compression='snappy')
    assert pq.read_table('data/'+path+'.parquet').equals(t)
ids=np.arange(1,50001,dtype='int32')
write('customers',customer_id=ids,region=ids%8)
for j in range(8):
    i=np.arange(j*125000,(j+1)*125000,dtype='int32')
    k=rng.integers(2,50001,len(i),dtype='int32')
    a=rng.integers(1,50000,len(i),dtype='int32')
    for d,key in [('balanced',k),('skewed',np.where(i%10<6,1,k))]:
        write(f'{d}/part-{j}',txn_id=i,customer_id=key,amount_cents=a)
    if j==0:
        for n in range(125):
            s=slice(n*1000,n*1000+1000)
            write(f'tiny/part-{n}',txn_id=i[s],customer_id=k[s],amount_cents=a[s])

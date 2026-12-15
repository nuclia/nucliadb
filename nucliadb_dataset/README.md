# NUCLIADB TRAIN CLIENT

Library to connect NucliaDB to Training APIs

## INSTALL

```
pip install nucliadb_dataset
```

## Partition download timeouts

```python
from nucliadb_dataset import NucliaDBDataset, Task

dataset = NucliaDBDataset(sdk, kbid, task=Task.FIELD_STREAMING, timeout=60.0)
dataset.read_partition(partition_id)
```

The timeout is in seconds and applies separately to establishing the connection
and waiting for data on the stream. It is not a deadline for the whole download.
The default, `None`, leaves both limits unset. A failed download raises the
original error and does not replace an existing Arrow file.

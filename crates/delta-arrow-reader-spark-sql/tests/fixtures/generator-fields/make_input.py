"""Write the four input rows with the same child nullability as Spark."""
from pathlib import Path
import sys

import pyarrow as pa

from family import ROWS, SCHEMA


def arrow_type(t):
    if isinstance(t, str):
        return {"long": pa.int64(), "string": pa.string()}[t]
    if t["type"] == "array":
        return pa.list_(pa.field("item", arrow_type(t["elementType"]), t["containsNull"]))
    if t["type"] == "map":
        return pa.map_(pa.field("key", arrow_type(t["keyType"]), False),
                       pa.field("value", arrow_type(t["valueType"]), t["valueContainsNull"]))
    return pa.struct([pa.field(f["name"], arrow_type(f["type"]), f["nullable"]) for f in t["fields"]])


if __name__ == "__main__":
    schema = pa.schema(list(arrow_type(SCHEMA)))
    batch = pa.record_batch([pa.array(col, type=f.type) for col, f in zip(zip(*ROWS), schema, strict=True)], schema=schema)
    with pa.ipc.new_stream(Path(sys.argv[1]), schema) as writer:
        writer.write_batch(batch)

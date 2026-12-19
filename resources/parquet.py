"""ParqBridge writer protocol. Diagnostics must never contain source values."""
import base64
import datetime as dt
import decimal
import json
import os
import sys
import traceback
import pyarrow as pa
import pyarrow.parquet as pq


def arrow_type(name):
    if name.startswith("decimal("):
        precision, scale = map(int, name[8:-1].split(","))
        if not 0 <= scale <= precision <= 76:
            raise ValueError("Invalid decimal precision or scale")
        return (pa.decimal128 if precision <= 38 else pa.decimal256)(precision, scale)
    return {
        "string": pa.string(), "binary": pa.binary(), "date": pa.date32(),
        "time": pa.time64("us"), "timestamp": pa.timestamp("us"),
        "utc": pa.timestamp("us", tz="UTC"), "bool": pa.bool_(),
    }.get(name) or pa.type_for_alias(name)


def convert(value, kind):
    if value is None:
        return None
    if kind == "binary":
        return base64.b64decode(value, validate=True)
    if kind == "string":
        return str(value)
    if kind.startswith("decimal"):
        return decimal.Decimal(str(value))
    if kind == "bool":
        if value in (True, 1, "1", "true", "t"):
            return True
        if value in (False, 0, "0", "false", "f"):
            return False
        raise ValueError()
    if "int" in kind:
        return int(str(value))
    if kind.startswith("float"):
        return float(value)
    if kind == "date":
        return dt.date.fromisoformat(value)
    if "." in value:
        fraction = value.split(".", 1)[1].split("+")[0].split("-")[0].rstrip("Z")
        if fraction[6:].strip("0"):
            raise ValueError()
    if kind == "time":
        time = dt.time.fromisoformat(value)
        if time.tzinfo:
            raise ValueError()
        return time
    stamp = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if kind == "utc":
        if stamp.tzinfo is None:
            raise ValueError()
        return stamp.astimezone(dt.timezone.utc)
    if stamp.tzinfo:
        raise ValueError()
    return stamp


def batches(config, schema):
    fields = config["schema"]
    columns = [[] for _ in fields]
    size = 0

    def flush():
        arrays = []
        for field, values in zip(schema, columns):
            try:
                arrays.append(pa.array(values, type=field.type))
            except Exception:
                raise RuntimeError("Invalid values in column " + field.name) from None
            values.clear()
        return pa.RecordBatch.from_arrays(arrays, schema=schema)

    for number, line in enumerate(sys.stdin.buffer, 1):
        if size and (size + len(line) > config["batch_bytes"] or len(columns[0]) >= config["row_group_size"]):
            yield flush()
            size = 0
        size += len(line)
        if config["transport"] == "tsv":
            row = [json.loads(cell) for cell in line.split(b"\t")]
        else:
            obj = json.loads(line)
            row = [obj[f["name"]] for f in fields]
        if len(row) != len(fields):
            raise RuntimeError("Invalid row width")
        for col, f, value in zip(columns, fields, row):
            try:
                if value is None and not f["nullable"]:
                    raise ValueError()
                col.append(convert(value, f["type"]))
            except Exception:
                raise RuntimeError(f"Invalid {f['name']} in row {number}") from None
    if size:
        yield flush()


def check(file, expected=None):
    reader = pq.ParquetFile(file)
    actual = reader.schema_arrow
    if expected is not None:
        if actual.names != expected.names or actual.types != expected.types:
            raise RuntimeError("Output schema differs from export schema")
    count = 0
    for batch in reader.iter_batches(batch_size=2048):
        count += batch.num_rows
        if expected is not None:
            for i, field in enumerate(expected):
                if not field.nullable and batch.column(i).null_count:
                    raise RuntimeError("Unexpected NULL in " + field.name)
    if count != reader.metadata.num_rows:
        raise RuntimeError("Footer row count mismatch")
    return count


def main(mode, config_path, path):
    with open(config_path, encoding="utf-8") as f:
        cfg = json.load(f)
    if mode == "doctor":
        versions = {"pyarrow": pa.__version__}
        if cfg["writer"] == "duckdb":
            import duckdb
            versions["duckdb"] = duckdb.__version__
        print(json.dumps(versions))
        return
    fields = cfg.get("schema")
    schema = pa.schema([pa.field(f["name"], arrow_type(f["type"]), nullable=f["nullable"])
                        for f in fields]) if fields else None
    if mode in ("write", "compact"):
        if os.name == "posix":
            import resource
            resource.setrlimit(resource.RLIMIT_FSIZE, (cfg["scratch_bytes"], resource.getrlimit(resource.RLIMIT_FSIZE)[1]))
        codec = cfg["compression"]
        codec = {"UNCOMPRESSED": "NONE", "LZ4_RAW": "LZ4"}.get(codec, codec)
        if mode == "compact":
            def inputs():
                for part in cfg["inputs"]:
                    yield from pq.ParquetFile(part).iter_batches(batch_size=cfg["row_group_size"])
            stream = inputs()
        else:
            stream = batches(cfg, schema)
        if cfg["writer"] == "duckdb" and mode == "write":
            import duckdb
            with duckdb.connect(config={"threads": "1", "memory_limit": "256MB", "max_temp_directory_size": "0B"}) as db:
                db.register("batch_source", pa.RecordBatchReader.from_batches(schema, stream))
                codec = {"NONE": "UNCOMPRESSED", "LZ4": "LZ4_RAW"}.get(codec, codec)
                db.execute("COPY batch_source TO ? (FORMAT PARQUET, COMPRESSION " + codec
                           + ", ROW_GROUP_SIZE " + str(int(cfg["row_group_size"])) + ")", [path])
        else:
            with pq.ParquetWriter(path, schema, compression=codec) as writer:
                pending = []
                size = rows = 0
                for batch in stream:
                    if pending and (size + batch.nbytes > cfg["batch_bytes"] or rows + batch.num_rows > cfg["row_group_size"]):
                        writer.write_table(pa.Table.from_batches(pending, schema), row_group_size=cfg["row_group_size"])
                        pending = []
                        size = rows = 0
                    pending.append(pa.RecordBatch.from_arrays(batch.columns, schema=schema))
                    rows += batch.num_rows
                    size += batch.nbytes
                if pending:
                    writer.write_table(pa.Table.from_batches(pending, schema), row_group_size=cfg["row_group_size"])
    print(json.dumps({"rows": check(path, schema)}))


if __name__ == "__main__":
    try:
        main(*sys.argv[1:])
    except Exception as exc:
        # Only relay our own validation messages. Library exceptions can echo row data.
        message = str(exc) if type(exc) is RuntimeError and traceback.extract_tb(exc.__traceback__)[-1].filename == __file__ else type(exc).__name__
        print(message, file=sys.stderr)
        sys.exit(1)

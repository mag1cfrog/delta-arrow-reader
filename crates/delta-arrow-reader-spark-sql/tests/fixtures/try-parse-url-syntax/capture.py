"""Capture TRY_PARSE_URL on malformed URIs and adjacent accepted inputs."""
import gzip
import json
from pathlib import Path
from pyspark.sql import SparkSession

def addresses():
    for char in (" ", "\t", "\u00a0", "\u007f", "<", ">", '"', "{", "}", "|", "\\", "^", "`", "%", "%0G"):
        for pattern in ("bad{}scheme://example.test/a?q=1", "https://ex{}ample.test/a?q=1",
                        "/p{}ath?q=1", "https://example.test/p?q={}1", "/p?q=1#frag{}ment"):
            yield pattern.format(char)
    yield from ("https://example.test/p?q=a%20b#frag", "/relative/p?q=1", "?q=1", "#f", "",
                "https://example.test/p?x=é", "urn:example:opaque", "hTtPs://Example.test/",
                "//example.test/path?q=1", "https://example.test/a[b]?q=1",
                "https://[::1]/a?q=1", "http://[fe80::1%en0]/x?q=1",
                "http://[bad]/p?q=1", "//[::1/p?q=1", "//", "http:", "tag:#frag",
                "0a://x/p?q=1", "a,b:c?q=1", "http://example.test/a#b#c", "/p?q=[1]",
                "/p#frag[1]", "/p:q/path", "#", "a:?", "a://?q=1", "x://h/p?q=1",
                "inva lid://spark.apache.org/path?query=1")
def literal(value):
    return "X'" + value.encode().hex() + "'"

def capture(spark):
    groups={"invalid":[], "accepted":[]}
    for uri in dict.fromkeys(addresses()):
        try:
            spark._jvm.java.net.URI(uri)
        except Exception as error:
            if "URISyntaxException" not in str(error):
                raise
            groups["invalid"].append(uri)
        else:
            groups["accepted"].append(uri)
    rows=[]
    for mode in (False, True):
        spark.conf.set("spark.sql.ansi.enabled", str(mode).lower())
        chunks = [(kind, values[start:start + 16]) for kind, values in groups.items()
                  for start in range(0, len(values), 16)]
        for group, uris in chunks:
            values=", ".join(f"({i}, {literal(v)})" for i,v in enumerate(uris))
            for part in ["HOST","PATH","QUERY","REF","PROTOCOL","FILE","AUTHORITY","USERINFO","UNKNOWN"]:
                for lookup in ["", ", 'q'"]:
                    sql=f"SELECT try_parse_url(CAST(v AS STRING), '{part}'{lookup}) AS result FROM VALUES {values} AS t(i,v) ORDER BY i"
                    df=spark.sql(sql)
                    rows.append(dict(ansi=mode,group=group,uris=uris,sql=sql,type=df.schema[0].dataType.simpleString(),
                                     rows=[row[0] for row in df.collect()]))
        sql="SELECT try_parse_url('inva lid://spark.apache.org/path?query=1', 'QUERY')"
        df=spark.sql(sql)
        rows.append(dict(ansi=mode,group="invalid",uris=["inva lid://spark.apache.org/path?query=1"],sql=sql,type=df.schema[0].dataType.simpleString(),rows=[r[0] for r in df.collect()]))
    return {"uris":groups, "cases":rows}

if __name__=="__main__":
    spark=SparkSession.builder.master("local[1]").appName("uri-validity").config("spark.ui.enabled","false").getOrCreate()
    try:
        assert spark.version=="4.2.0"
        data=(json.dumps(capture(spark),sort_keys=True,separators=(",",":"))+"\n").encode()
        Path(__file__).with_name("spark.json.gz").write_bytes(gzip.compress(data,mtime=0))
    finally:
        spark.stop()

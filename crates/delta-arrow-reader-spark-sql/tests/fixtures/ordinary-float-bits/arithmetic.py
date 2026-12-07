"""Reproduce the operation order for the documented inputs on the diagnostic Mac."""
import json
import math
import struct
from pathlib import Path

def bits(x):
    return struct.pack(">d", x).hex()

def moments(values, spark):
    n = mean = m2 = m3 = m4 = 0.0
    trace = []
    for x in values:
        old = n
        n += 1.0
        delta = x - mean
        shift = delta / n
        mean += shift
        if spark:
            m2 += delta * (delta - shift)
            m3 = (m3 - 3.0 * shift * m2) + delta * (delta * delta - shift * shift)
            m4 = ((m4 - 4.0 * shift * m3) - 6.0 * (shift * shift) * m2) + delta * (delta * (delta * delta) - shift * (shift * shift))
        else:
            left2, left3 = m2, m3
            m2 += delta * shift * old
            m3 = (m3 + shift * shift * delta * old * (old - 1.0)) + 3.0 * shift * (-left2)
            m4 = ((m4 + shift * shift * shift * delta * old * (old * old - old + 1.0)) + 6.0 * shift * shift * left2) + 4.0 * shift * (-left3)
        trace.append({k:bits(v) for k,v in [('mean',mean),('m2',m2),('m3',m3),('m4',m4)]})
    skew = math.sqrt(n) * m3 / math.sqrt(m2 * m2 * m2)
    kurt = n * m4 / (m2 * m2) - 3.0
    return dict(trace=trace, skewness=bits(skew), kurtosis=bits(kurt))

def main():
    root=Path(__file__).resolve().parent
    capture=json.loads((root/'spark-macos.json').read_text())
    spark={r['id']:r['bits'][0] for r in capture if not r['ansi']}
    trace={}
    for i,vals in enumerate([[-10.,-20.,100.,1000.],[-1000.,-100.,10.,20.]],1):
        name=f'aggregate.aggregate.skewness/{i:02}'
        reference=moments(vals, True)
        candidate=moments(vals, False)
        assert reference['skewness']==spark[name]
        if i==1:assert reference['kurtosis']==spark['aggregate.aggregate.kurtosis/01']
        trace[name]=dict(inputs=vals,spark=reference,staging=candidate)
    # Both engines reach the exact centered sums for these three pairs.
    xmk,ymk,ck,n=6.,2.,3.,3.
    trace['corr']={'spark':bits(ck/math.sqrt(xmk*ymk)),
                   'staging':bits((ck/n)/math.sqrt(xmk/n)/math.sqrt(ymk/n))}
    assert trace['corr']['spark']==spark['aggregate.aggregate.corr/01']
    jvm=json.loads((root/'spark-operations.json').read_text())['cot']
    trace['cot']={'jvm_tan':jvm['math_tan'],'macos_tan':bits(math.tan(1.0)),
                  'spark':jvm['spark_cot'],'staging':bits(1.0/math.tan(1.0))}
    (root/'macos-arithmetic.json').write_text(json.dumps(trace,indent=2)+'\n')
if __name__=='__main__':
    main()

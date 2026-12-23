"""Run from the unpacked report with Python 3.10+; stdlib only."""
import hashlib,json,statistics
from pathlib import Path

BASE=Path(__file__).resolve().parent
STEPS=[1,2,4,8,16,32]
MIB=2**20

def require(condition,label):
    if not condition:raise ValueError(label)

def validate(d,first,n=32):
    require(d['complete'] is True and d['branches']==n and d['scale']==4 and d['guest_bytes']==384*MIB,'workload')
    require(d['sampling']=='linux_meminfo_over_ssh' and d['source_buffers']>0,'sampling')
    second={'fork':'independent','independent':'fork'}[first]
    expected=[(arm,i) for arm in (first,second) for i in STEPS if i<=n]
    require([(s['arm'],s['n']) for s in d['samples']]==expected,'missing, duplicate or unordered checkpoint')
    total=set();base={};deltas={}
    for row in d['samples']:
        arm,i=row['arm'],row['n']
        require(row['min_buffers_at_creation']==d['source_buffers'],'prewarm')
        require(base.setdefault(arm,row['baseline'])==row['baseline'],'source-only baseline changed')
        for measure,count in [('baseline',1),('plateau',i+1)]:
            v=row[measure];linux=v['linux_samples']
            require(v['memory_put_away']==0 and v['memory_given']==count*d['guest_bytes'],'unexpected paging or allocation')
            require(len(linux)==3,'sample count')
            for x in linux:
                require(x['swap_total_bytes']==0 and 0<x['available_bytes']<x['total_bytes'],'swap or invalid pressure')
                total.add(x['total_bytes'])
            raw=[x['total_bytes']-x['available_bytes'] for x in linux]
            require(len(set(raw))==3 and raw==v['memory_in_use_samples'],'duplicate or mismatched counters')
            require(statistics.median(raw)==v['median_bytes'],'median')
        delta=row['plateau']['median_bytes']-row['baseline']['median_bytes']
        require(row['delta_bytes']==delta,'delta');deltas[arm,i]=delta
    require(len(total)==1,'inconsistent worker memory size')
    require(all(deltas['independent',i]>0 for i in STEPS if i<=n),'no positive denominator for reduction')
    return [(i,deltas['fork',i]/MIB,deltas['independent',i]/MIB,100*(1-deltas['fork',i]/deltas['independent',i])) for i in STEPS if i<=n]

def verify_trace(trace,journal,arm):
    require(len(trace)>1 and trace[0]['seconds']==0,'trace start')
    require(all(a['seconds']<b['seconds'] for a,b in zip(trace,trace[1:])),'time order')
    require(all(x['put_away']==0 and x['workers']<=1 and 0<=x['running']<=x['guests']<=33 for x in trace),'observer telemetry')
    require(journal['distinct_machines_created']==65,'distinct guest creations')
    other='fork' if arm=='independent' else 'independent'
    bounds=journal['creation_seconds']
    require(bounds[arm][0]<bounds[arm][1]<bounds[other][0]<bounds[other][1],'arm order')
    peaks=[i for i,x in enumerate(trace) if x['guests']==x['running']==33 and x['workers']==1 and x['assigned']==33*384*MIB and x['put_away']==0]
    first=[i for i in peaks if bounds[arm][1]<trace[i]['seconds']<bounds[other][0]]
    second=[i for i in peaks if bounds[other][1]<trace[i]['seconds']]
    require(first and second and any(x['running']==x['guests']==1 for x in trace[first[-1]:second[0]]),'peaks or teardown missing')

def main():
    meta=json.loads((BASE/'run.json').read_text())
    require(set(meta['files_sha256'])=={'independent-first.json','fork-first.json','independent-trace.json','fork-trace.json','verify.py','density.rs','README.md'},'manifest incomplete')
    require(meta['cleanup']==dict(vm='TERMINATED',original_profile=True,inventory=[0,0,0,0],telemetry_restored=True,guard_inactive=True),'cleanup missing')
    hosts=set()
    for name,digest in meta['files_sha256'].items():
        require(Path(name).name==name and hashlib.sha256((BASE/name).read_bytes()).hexdigest()==digest,'checksum')
    for arm in ('independent','fork'):
        d=json.loads((BASE/(arm+'-first.json')).read_text())
        rows=validate(d,arm)
        trace=json.loads((BASE/(arm+'-trace.json')).read_text())
        journal=meta['journals'][arm]
        verify_trace(trace,journal,arm)
        hosts.add(d['samples'][0]['baseline']['linux_samples'][0]['total_bytes'])
        require(journal['committed']=={'branch':32,'init-source':33,'snapshot':1},'journal counts')
        require(journal['remaining']==[0,0,0,0],'cleanup')
        print(arm+' first: additional guests | fork MiB | independent MiB | lower delta %')
        for i,f,u,pct in rows:print(f'{i:2} {f:10.2f} {u:10.2f} {pct:7.2f}')
    require(len(hosts)==1 and 30*2**30 < next(iter(hosts)) <= 32*2**30,'worker size')
    print('PASS: both orders, 32 additional guests per arm, all checkpoints valid')

if __name__=='__main__':main()

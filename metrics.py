import json, statistics, sys
from pathlib import Path
files=[p for p in Path('events').iterdir() if p.is_file() and not p.name.startswith('.')]
if not files: sys.exit('Run a case first')
for path in sorted(files,key=lambda f:f.stat().st_mtime):
    stages={}
    for line in path.open():
        try: e=json.loads(line)
        except ValueError: continue
        if e['Event']=='SparkListenerApplicationStart':
            print('\n',e['App Name'],path.name)
            print('stage.try tasks median_ms max_ms max_read_MiB disk_spill_MiB memory_spill_MiB GC_ms')
        if e['Event']=='SparkListenerTaskEnd' and e['Task End Reason']['Reason']=='Success':
            stages.setdefault((e['Stage ID'], e['Stage Attempt ID']),[]).append(e['Task Metrics'])
    for (s,a),ms in stages.items():
        times=[m['Executor Run Time'] for m in ms]
        reads=[sum(m.get('Shuffle Read Metrics',{}).get(k,0) for k in ['Local Bytes Read','Remote Bytes Read']) for m in ms]
        print(f'{s}.{a}',len(ms),statistics.median(times),max(times),round(max(reads)/2**20,2),
              *(round(sum(m[k] for m in ms)/2**20,2) for k in ['Disk Bytes Spilled','Memory Bytes Spilled']),
              sum(m['JVM GC Time'] for m in ms))

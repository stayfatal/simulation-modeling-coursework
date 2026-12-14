"""Оценка поправки на конкуренцию по старым данным и проверка на новом тесте."""
import csv,json,random,statistics,sys
from pathlib import Path
import simpy
sys.path.insert(0,'/work')
import research
P=Path('/work/results')
def read(name):
 with (P/name).open(encoding='utf-8') as f:return list(csv.DictReader(f))
rows=read('calibration_service.csv')
times={k:[float(r[k]) for r in rows] for k in ['t_a_ms','t_b_query_ms','t_b_app_ms']}
train=read('calibration_load.csv');test=read('load_test.csv')

def simulate(v,clients,scale=1,seed=1,duration=15,warm=3):
 rng=random.Random(seed); env=simpy.Environment();db=simpy.Resource(env,capacity=2);pool=simpy.Resource(env,capacity=8);app=simpy.Resource(env,capacity=4);done=[]
 def req():
  start=env.now
  with pool.request() as c:
   yield c
   contended=db.count >= db.capacity
   with db.request() as core:
    yield core
    delay=rng.choice(times['t_a_ms' if v=='A' else 't_b_query_ms'])/1000
    yield env.timeout(delay*(scale if contended else 1))
  if v=='B':
   with app.request() as a:
    yield a
    yield env.timeout(rng.choice(times['t_b_app_ms'])/1000)
  if start>=warm and env.now<=warm+duration:done.append(env.now-start)
 def client():
  while True:yield env.process(req())
 for _ in range(clients):env.process(client())
 env.run(until=warm+duration)
 return len(done)/duration

def observed(data,v,n):return float(next(x['throughput_rps'] for x in data if x['variant']==v and int(x['clients'])==n))

def predict(v,n,scale,seconds=8):return statistics.mean(simulate(v,n,scale,seed=s,duration=seconds,warm=2) for s in (11,22,33))
scales={}
for v in 'AB':
 target=statistics.mean(observed(train,v,n) for n in (4,8))
 lo,hi=.8,1.8
 for _ in range(7):
  mid=(lo+hi)/2
  y=statistics.mean(predict(v,n,mid,seconds=5) for n in (4,8))
  if y>target:lo=mid
  else:hi=mid
 scales[v]=(lo+hi)/2
print('Коэффициенты калибровки по прежнему тесту:',scales,flush=True)
result=[]
for v in 'AB':
 for n in (1,2,4,8):
  actual=observed(test,v,n);before=predict(v,n,1,seconds=15);after=predict(v,n,scales[v],seconds=15)
  result.append({'variant':v,'clients':n,'validation_rps':actual,'original_rps':before,'new_rps':after,'original_error_pct':100*(before/actual-1),'new_error_pct':100*(after/actual-1)})
  print(v,n,round(actual,1),round(before,1),round(after,1),'ошибка',round(100*(before/actual-1),1),round(100*(after/actual-1),1),flush=True)
summary={'scales':scales,'results':result,'mean_abs_error_before':statistics.mean(abs(r['original_error_pct']) for r in result),'mean_abs_error_after':statistics.mean(abs(r['new_error_pct']) for r in result)}
(P/'comparison.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf-8')
with (P/'comparison.csv').open('w',encoding='utf-8',newline='') as f:
 w=csv.DictWriter(f,fieldnames=result[0].keys());w.writeheader();w.writerows(result)
print('Средняя абсолютная ошибка: до',round(summary['mean_abs_error_before'],2),'%, после',round(summary['mean_abs_error_after'],2),'%',flush=True)

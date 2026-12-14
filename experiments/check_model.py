import json,sys
from pathlib import Path
sys.path.insert(0,'/work')
import research
T={'t_a_ms':[5.0], 't_b_query_ms':[4.0], 't_b_app_ms':[1.0]}
a=research.simulate('A',T,clients=1,duration=10,warm=2,seed=1)
b=research.simulate('B',T,clients=1,duration=10,warm=2,seed=1)
heavy=research.simulate('A',T,clients=8,duration=10,warm=2,seed=1)
one=research.simulate('A',T,rate=100,duration=10,warm=2,seed=123)
two=research.simulate('A',T,rate=100,duration=10,warm=2,seed=123)
checks=[{'name':'Один клиент, вариант А','observed':round(a['throughput'],2),'expected':'200 запросов/с (допуск 1)','passed':abs(a['throughput']-200)<1},
{'name':'Один клиент, вариант Б','observed':round(b['throughput'],2),'expected':'200 запросов/с (допуск 1)','passed':abs(b['throughput']-200)<1},
{'name':'Насыщение двух каналов БД','observed':round(heavy['throughput'],2),'expected':'400 запросов/с (допуск 2)','passed':abs(heavy['throughput']-400)<2},
{'name':'Воспроизводимость одного зерна','observed':one['completed'],'expected':'равенство статистики повторных прогонов','passed':one==two}]
p=Path('/work/results/check_model.json');p.write_text(json.dumps(checks,ensure_ascii=False,indent=2));print(json.dumps(checks,ensure_ascii=False,indent=2));assert all(c['passed'] for c in checks)

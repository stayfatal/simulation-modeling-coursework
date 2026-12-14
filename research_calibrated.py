"""Экспериментальная модель с поправкой на конкуренцию, откалиброванной на стенде с 2 ядрами."""
import csv, json, os, random, statistics, sys
from pathlib import Path
import numpy as np
import simpy
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

OUT = Path('/work/results'); OUT.mkdir(exist_ok=True)
os.environ['RESULTS_DIR'] = str(OUT)
sys.path.insert(0, '/work/experiment')
import bench


def simulate(variant, times, rate=100, clients=None, duration=30, warm=5, seed=1, cores=2, pool_size=8, apps=4, timeout=1):
    rng = random.Random(seed)
    env = simpy.Environment()
    db = simpy.Resource(env, capacity=cores)
    pool = simpy.Resource(env, capacity=pool_size)
    app = simpy.Resource(env, capacity=apps)
    latencies, waiting = [], []
    counts = {'arrivals': 0, 'errors': 0}
    # Эмпирическая поправка к времени обслуживания при очереди за каналом БД.
    # Получена по отдельному измерению стенда с двумя ядрами; не универсальна.
    contention_factor = {'A': 1.03828125, 'B': 1.17109375}[variant]
    db_times = times['t_a_ms' if variant == 'A' else 't_b_query_ms']
    app_times = times['t_b_app_ms']

    def request():
        start = env.now
        measured = start >= warm
        if measured: counts['arrivals'] += 1
        with pool.request() as conn:
            got = yield conn | env.timeout(timeout)
            if conn not in got:
                if measured: counts['errors'] += 1
                return
            qstart = env.now
            contended = db.count >= db.capacity
            with db.request() as core:
                yield core
                if measured: waiting.append(env.now-qstart)
                factor = contention_factor if cores == 2 and contended else 1.0
                yield env.timeout(rng.choice(db_times)/1000 * factor)
        if variant == 'B':
            with app.request() as slot:
                yield slot
                yield env.timeout(rng.choice(app_times)/1000)
        if measured and env.now <= duration+warm:
            latencies.append(env.now-start)

    def open_source():
        while True:
            yield env.timeout(rng.expovariate(rate))
            env.process(request())
    def closed_client():
        while True:
            yield env.process(request())
    if clients is None: env.process(open_source())
    else:
        for _ in range(clients): env.process(closed_client())
    env.run(until=duration+warm)
    return {'variant':variant, 'rate':rate if clients is None else None, 'clients':clients,
            'cores':cores,'pool':pool_size,'apps':apps,'seed':seed,
            'throughput':len(latencies)/duration,
            'mean_ms':1000*statistics.mean(latencies) if latencies else 0,
            'p95_ms':float(1000*np.percentile(latencies,95)) if latencies else 0,
            'db_wait_ms':1000*statistics.mean(waiting) if waiting else 0,
            'error_pct':100*counts['errors']/counts['arrivals'] if counts['arrivals'] else 0,
            'completed':len(latencies)}


def save_csv(path, rows):
    with open(path,'w',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f, fieldnames=rows[0].keys()); w.writeheader(); w.writerows(rows)


def plot_lines(rows, x, y, filename, ylabel, group='variant', title=None):
    fig,ax=plt.subplots(figsize=(8,4.5))
    for key in sorted({r[group] for r in rows}):
        a=[r for r in rows if r[group]==key]
        xs=sorted({r[x] for r in a})
        ys=[statistics.mean(r[y] for r in a if r[x]==v) for v in xs]
        ax.plot(xs,ys,marker='o',label=str(key))
    ax.set(xlabel={'rate':'Интенсивность, запросов/с','clients':'Число клиентов','pool':'Размер пула соединений'}[x], ylabel=ylabel, title=title)
    ax.grid(True,alpha=.3); ax.legend(title='Вариант'); fig.tight_layout(); fig.savefig(OUT/filename,dpi=180); plt.close(fig)


def main():
    if '--model-only' not in sys.argv:
        print('1. Повторные замеры одиночных запросов',flush=True)
        bench.exp_service(200,20,2026)
        print('2. Нагрузочный тест',flush=True)
        bench.exp_load([1,2,4,8],4,1,2026)
    with open(OUT/'service_times.csv',encoding='utf-8') as f: rows=list(csv.DictReader(f))
    times={k:[float(r[k]) for r in rows] for k in ['t_a_ms','t_b_query_ms','t_b_app_ms']}
    print('3. Проверка модели в замкнутом контуре',flush=True)
    closed=[simulate(v,times,clients=n,seed=seed) for v in 'AB' for n in [1,2,4,8] for seed in range(3)]
    save_csv(OUT/'simulation_closed.csv',closed)
    print('4. Аналитическая проверка M/G/1',flush=True)
    a=[x/1000 for x in times['t_a_ms']]
    arrival=150
    rho=arrival*statistics.mean(a)
    expected_wait=1000*arrival*statistics.mean(x*x for x in a)/(2*(1-rho))
    validation=[simulate('A',times,rate=arrival,seed=seed,cores=1,pool_size=10000,timeout=100,duration=120,warm=10) for seed in range(5)]
    (OUT/'analytic_validation.json').write_text(json.dumps({'rate':arrival,'rho':rho,'analytic_wait_ms':expected_wait,'simulation_wait_ms':statistics.mean(x['db_wait_ms'] for x in validation),'runs':validation},ensure_ascii=False,indent=2),encoding='utf-8')
    print('5. Эксперимент с открытым потоком',flush=True)
    opened=[simulate(v,times,rate=rate,seed=seed,duration=30,warm=5) for v in 'AB' for rate in [100,200,400,600,800,1000,1200,1500] for seed in range(5)]
    save_csv(OUT/'simulation_open.csv',opened)
    sensitivity=[simulate(v,times,rate=600,seed=seed,pool_size=pool) for v in 'AB' for pool in [1,2,4,8,16] for seed in range(3)]
    save_csv(OUT/'simulation_pool.csv',sensitivity)
    plot_lines(opened,'rate','p95_ms','model_latency.png','95-й процентиль, мс',title='Время отклика модели')
    plot_lines(opened,'rate','throughput','model_throughput.png','Обработано запросов/с',title='Пропускная способность модели')
    plot_lines(sensitivity,'pool','p95_ms','model_pool.png','95-й процентиль, мс',title='Влияние размера пула')
    with open(OUT/'load_test.csv',encoding='utf-8') as f: actual=list(csv.DictReader(f))
    for r in actual:
        for k in ['clients','throughput_rps','p95_ms']: r[k]=float(r[k])
    plot_lines(actual,'clients','throughput_rps','bench_throughput.png','Обработано запросов/с',title='Результаты нагрузочного теста PostgreSQL')
    fig,ax=plt.subplots(figsize=(11,3.8)); ax.set_xlim(0,11); ax.set_ylim(0,4); ax.axis('off')
    from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
    def box(x,y,w,h,t,color):
        ax.add_patch(FancyBboxPatch((x,y),w,h,boxstyle='round,pad=0.08',facecolor=color,edgecolor='#333333'))
        ax.text(x+w/2,y+h/2,t,ha='center',va='center',fontsize=10)
    def arrow(x1,y1,x2,y2):ax.add_patch(FancyArrowPatch((x1,y1),(x2,y2),arrowstyle='->',mutation_scale=15,color='#333333'))
    box(.2,1.5,1.6,.8,'Поток\nзаявок','#eaf1fa');box(2.4,1.5,1.6,.8,'Пул\nсоединений','#fff3dc')
    box(4.6,1.5,1.6,.8,'Каналы БД\nA или Б','#e8f4ec');box(7,2.7,1.8,.8,'Приложение\nтолько Б','#eaf1fa')
    box(9.2,1.5,1.4,.8,'Ответ','#e8f4ec');box(2.4,.1,1.6,.8,'Отказ по\nтаймауту','#fae8e8')
    arrow(1.8,1.9,2.4,1.9);arrow(4,1.9,4.6,1.9);arrow(6.2,2.15,7,3.1);arrow(8.8,3.1,9.9,2.3);arrow(6.2,1.7,9.2,1.7);arrow(3.2,1.5,3.2,.9)
    ax.text(7.5,1.85,'A',fontsize=10);ax.text(6.5,2.8,'Б',fontsize=10)
    fig.tight_layout();fig.savefig(OUT/'model_scheme.png',dpi=180);plt.close(fig)
    summary={'sample_size':len(rows),'means_ms':{k:statistics.mean(v) for k,v in times.items()},'closed_model':closed,'open_model':opened,'actual_load':actual}
    (OUT/'summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf-8')
    print('Готово: результаты, таблицы и графики находятся в results/',flush=True)

if __name__ == '__main__': main()

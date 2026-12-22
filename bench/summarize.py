import json, sys, glob, os, re, statistics as st
out = sys.argv[1]
rows = {}
for f in glob.glob(os.path.join(out, '*.json')):
    tag = re.sub(r'(-first)?-f\d+$', '', os.path.basename(f)[:-5])
    if os.path.getsize(f) == 0:
        continue
    for r in json.load(open(f)):
        bench = r['benchmark'].rsplit('.', 1)[-1]
        p = r.get('params', {})
        if 'length' not in p or 'diff' not in p:
            continue
        key = (tag.split('-')[0], p.get('length'), p.get('diff'))
        col = tag.split('-', 1)[1] if tag.startswith(('heap', 'offheap')) else bench
        rows.setdefault(key, {}).setdefault(col, []).append(r['primaryMetric']['score'])
cols = {}
for k, v in rows.items():
    cols.setdefault(k[0], set()).update(v)
print(open(os.path.join(out, 'env.txt')).read())
for group in sorted(cols):
    order = [c for c in ['base', 'v32', 'u', 'u32', 'u64', 'u128', 'u256', 't', 't4', 'loop', 'compareUnsigned', 'equals'] if c in cols[group]]
    print(f'\n### {group} (ns/op, mean of forks)\n')
    print('| length | diff | ' + ' | '.join(order) + ' |')
    print('|---:|---|' + '---:|' * len(order))
    for k in sorted((k for k in rows if k[0] == group), key=lambda k: (int(k[1]), k[2])):
        print(f'| {k[1]} | {k[2]} | ' + ' | '.join(f'{st.mean(rows[k][c]):.2f}' if c in rows[k] else '' for c in order) + ' |')

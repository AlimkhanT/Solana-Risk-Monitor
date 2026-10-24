def report(c,version):
    lines=['OFFLINE/STARTER REPORT — not a safety certificate']
    for table in ('discoveries','admissions','sampling_windows','observations','scheduled_checks','snapshots'):
        lines.append(f'{table}: '+str(c.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]))
    lines.append('Admission decisions (decision, reason, count):')
    lines.extend(str(tuple(r)) for r in c.execute('SELECT decision,reason,COUNT(*) FROM admissions GROUP BY decision,reason ORDER BY decision,reason'))
    lines.append('Synthetic/manual pilot observations are not a research cohort.')
    lines.append('Checks by status:')
    lines.extend(str(tuple(r)) for r in c.execute('SELECT status,COUNT(*) FROM scheduled_checks GROUP BY status'))
    lines.append('Labels (label, outcome, coverage, count; counts only, not predictive performance):')
    lines.extend(str(tuple(r)) for r in c.execute(
        "SELECT label,outcome,CASE WHEN coverage_ok=1 THEN 'coverage_ok' WHEN coverage_ok=0 THEN 'INCOMPLETE_COVERAGE' "
        "ELSE 'LEGACY_NO_COVERAGE_FLAG' END AS cov,COUNT(*) "
        'FROM label_results WHERE version=? GROUP BY label,outcome,cov ORDER BY label',(version,)))
    lines.append('UNKNOWN reasons:')
    lines.extend(str(tuple(r)) for r in c.execute("SELECT label,reason,COUNT(*) FROM label_results WHERE version=? AND outcome='UNKNOWN' GROUP BY label,reason",(version,)))
    lines.append('TODO (task 8, required for the continue/stop rule): coverage denominators over ALL admitted '
                 'elapsed observations, delay distribution, late cohort, source outage coverage.')
    return '\n'.join(lines)

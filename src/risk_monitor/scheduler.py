def mark_missed(c,now,grace_seconds):
    with c:
        cur=c.execute("UPDATE scheduled_checks SET status='MISSED' WHERE status='PENDING' AND due_at<?",
                      (now-grace_seconds,))
    return cur.rowcount


def due(c,now):
    return c.execute("SELECT * FROM scheduled_checks WHERE status='PENDING' AND due_at<=? ORDER BY due_at,id",(now,)).fetchall()

RAYDIUM_POOL_CREATION_FEE_ACCOUNT = "DNXgeM9EiiaAbaWvwjHj9fQQLAX5ZsfHyvmYUNRAdNC8"


def register(
    c,
    mint,
    pool,
    detected_at,
    source="manual",
    event_time=None,
    initial_wsol_raw=None,
    initial_target_raw=None,
    initial_k_raw=None,
):
    with c:
        c.execute(
            """INSERT OR IGNORE INTO discoveries(
                mint,pool,detected_at,source,event_time,initial_wsol_raw,initial_target_raw,initial_k_raw
            ) VALUES(?,?,?,?,?,?,?,?)""",
            (
                mint,
                pool,
                detected_at,
                source,
                event_time,
                str(initial_wsol_raw) if initial_wsol_raw is not None else None,
                str(initial_target_raw) if initial_target_raw is not None else None,
                str(initial_k_raw) if initial_k_raw is not None else None,
            ),
        )
        disc_id = c.execute('SELECT id FROM discoveries WHERE mint=? AND pool=?', (mint, pool)).fetchone()[0]
        if initial_wsol_raw is not None or event_time is not None:
            c.execute(
                """UPDATE discoveries
                   SET event_time = COALESCE(?, event_time),
                       initial_wsol_raw = COALESCE(?, initial_wsol_raw),
                       initial_target_raw = COALESCE(?, initial_target_raw),
                       initial_k_raw = COALESCE(?, initial_k_raw)
                   WHERE id = ?""",
                (
                    event_time,
                    str(initial_wsol_raw) if initial_wsol_raw is not None else None,
                    str(initial_target_raw) if initial_target_raw is not None else None,
                    str(initial_k_raw) if initial_k_raw is not None else None,
                    disc_id,
                ),
            )
    return disc_id


class PoolDiscovery:
    def poll(self):
        raise NotImplementedError('Run the feasibility check (task 3) with official Raydium IDs/IDL first')

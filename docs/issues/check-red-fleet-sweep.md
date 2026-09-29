# stipulator check red on three requirements (fleet sweep 2026-08-27)

The weekly fleet sweep found `stipulator check` failing here:
REQ-reclaim-range-delete, REQ-reclaim-targeted, and
REQ-strat-registry-config are red with no excusing gaps. Undiagnosed;
the tool-phase releases (gofresh/gomutant/stipulator) are the likely
disturbance, the reds themselves need a look.

Lands: 1 of docs/plans/consumer-asks.md — the chunk's gate runs
stipulator check, which forces the diagnosis before anything else
ships.

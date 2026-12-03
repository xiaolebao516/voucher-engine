# Initial-order fault experiments

Run these with Python 3.11, Docker Compose 2.24.4 or later, and the isolated Compose file in `bench/initial-order-lab` on `experiment/initial-order-lab`. Give each run a fresh output directory and a unique project name. The overlay disables published ports and uses a probe on the Compose network. The stock fixtures and fault controls stay inside the experiment.

```powershell
python run.py baseline --repo <baseline-worktree> --revision 86dbf35 --compose <lab-compose.yml> --project voucher-faults-baseline --output <baseline-evidence>
python run.py candidate --repo <candidate-worktree> --revision e01b20c --compose <lab-compose.yml> --project voucher-faults-candidate --output <candidate-evidence>
python compare.py <baseline-evidence> <candidate-evidence>
python burst.py --artifact-run <baseline-evidence> --repo <baseline-worktree> --compose <lab-compose.yml> --project voucher-faults-burst-a --output <baseline-burst-evidence>
python burst.py --artifact-run <candidate-evidence> --repo <candidate-worktree> --compose <lab-compose.yml> --project voucher-faults-burst-b --output <candidate-burst-evidence>
```

`instrument.py` applies hooks to Git exports before building. The hooks halt the JVM immediately after a successful Redis Lua reservation, inject exceptions at the initial publish and baseline Redis rollback call sites, raise an exception after a real routed broker ACK, and suppress the application's confirm observation while consumers are gated. Redis and RabbitMQ stay up for the call-site exceptions. The separate burst removes and restores the actual RabbitMQ binding and submits 160 old and 40 fresh users.

The runner retains raw request, Redis, MySQL and RabbitMQ snapshots in `raw.json`, and keeps `app.log` and `build.log` in the run directory. Queue measurements are samples. Timing comparisons should be taken between events within the same run.

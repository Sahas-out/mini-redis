# raw.csv -> summary.csv: the median rep per configuration, plus ops per
# CPU-second.
#
# Median rather than mean because a single run descheduled by something else on
# the machine skews a mean badly and a median not at all. With the default 3
# reps that is simply the middle value.

BEGIN { FS = OFS = "," }

NR == 1 { next } # header

{
	key = $1 OFS $2 OFS $3 OFS $4 OFS $5 OFS $6
	if (!(key in seen)) { order[++n] = key; seen[key] = 1 }
	c = ++count[key]
	rps[key, c] = $8
	p50[key, c] = $11
	p99[key, c] = $13
	cpu[key, c] = $15
	rss[key, c] = $16
	hwm[key, c] = $17
}

# median pulls the middle value of one column for one config. It sorts by rps so
# every column reported comes from the same run rather than being assembled from
# the middles of independently sorted columns — a row that never happened.
function median(key, arr, i, j, m, idx, tmp) {
	m = count[key]
	for (i = 1; i <= m; i++) idx[i] = i
	for (i = 1; i <= m; i++)
		for (j = i + 1; j <= m; j++)
			if (rps[key, idx[i]] + 0 > rps[key, idx[j]] + 0) {
				tmp = idx[i]; idx[i] = idx[j]; idx[j] = tmp
			}
	return idx[int((m + 1) / 2)]
}

END {
	print "profile,command,clients,pipeline,payload,requests,reps,rps,p50_ms,p99_ms,cpu_s,cores,req_per_cpu_s,rss_mb"
	for (i = 1; i <= n; i++) {
		key = order[i]
		k = median(key)
		split(key, f, OFS)
		n_req = f[6]

		# Efficiency is requests per CPU-second, not rps per CPU-second: rps is
		# already a per-wall-second rate, so dividing it by the run's CPU
		# seconds mixes units and produces a number that means nothing.
		perCpu = (cpu[key, k] + 0 > 0) ? n_req / cpu[key, k] : 0

		# Average cores busy = CPU seconds over wall seconds, and wall seconds is
		# requests/rps. This is the column that makes the comparison honest:
		# Redis executes on one thread and cannot exceed ~1.
		wall = n_req / rps[key, k]
		cores = (wall > 0) ? cpu[key, k] / wall : 0

		printf "%s,%d,%.0f,%s,%s,%s,%.2f,%.0f,%.1f\n",
			key, count[key], rps[key, k], p50[key, k], p99[key, k],
			cpu[key, k], cores, perCpu, rss[key, k] / 1024
	}
}

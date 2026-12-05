# phase 0a: the path. No mesh, one call at a time and 5,000 calls/s with 1 KiB: the pods on their nodes, the calls
# crossing the nodes, fortio holding the rate
side p0a check N0-nosidecar CS_POINTS=one:1024,5000:1024

# phase 0b: 3 server pods left Istio's server sidecars at 0.79 core (one fresh deployment). Two more fresh
# deployments of the same point: 3 server pods are the layout only if every run stays below 0.8 core.
side p0b-s3r2 cap/s3-r2 I2all-all CS_POINTS=10000:16384 CS_SERVERS=3
side p0b-s3r3 cap/s3-r3 I2all-all CS_POINTS=10000:16384 CS_SERVERS=3

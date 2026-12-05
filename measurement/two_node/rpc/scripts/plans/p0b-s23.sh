# phase 0b, the server pods grown: with one server pod the server sidecar caps at 1.0 core (Linkerd 93.8%, Istio 61.5%
# of 10,000 calls/s). The same heaviest point with 2 and with 3 server pods (the smallest count where no thread reaches
# 0.8 core is the layout of every configuration).
side p0b-s2 cap/s2 L2all-all,I2all-all CS_POINTS=10000:16384 CS_SERVERS=2
side p0b-s3 cap/s3 L2all-all,I2all-all CS_POINTS=10000:16384 CS_SERVERS=3

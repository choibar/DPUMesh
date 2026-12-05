# phase 0b: client pods, connections, server pods at the heaviest point (10,000 calls/s, 16 KiB, every policy) with
# one server pod: ActualQPS >= 99% and every proxy and fortio thread < 0.8 core? The waypoint is large here (4 x 4, a
# replica pair per node) so it does not cap; its size is phase 0c's.
side p0b-side cap/s1 N0-nosidecar,L2all-all,I2all-all CS_POINTS=10000:16384 CS_SERVERS=1
amb p0b-amb cap/s1/amb-ab-4x4 A2all-all ab 4x4 CS_POINTS=10000:16384 CS_SERVERS=1
cil p0b-cil cap/s1 C2all-all met CS_POINTS=10000:16384 CS_SERVERS=1

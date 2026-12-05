# phase 1, the measurement: 9 configurations x 3 sizes x (one call at a time + 1,000, 2,500, 5,000, 10,000 calls/s),
# each configuration on a fresh deployment, per size one call at a time first, then the loads from low to high.
#   server pods: 3 (phase 0b: the smallest count with every thread below 0.8 core), 4 client pods x 32 connections
#   ambient's waypoint per load (phase 0c: the first of 1x2 -> 1x4 -> 2x4 whose busiest thread stays below 0.8 core
#   in A2-l7 and A2all-all, never smaller at a higher load; the 1-replica waypoint on jet1, 2 x 4 one replica per node):
#     1x2 on jet1   one call at a time (every size); 64 B and 1 KiB up to 5,000; 16 KiB up to 2,500
#     1x4 on jet1   64 B and 1 KiB at 10,000; 16 KiB at 5,000
#     2x4 ab        16 KiB at 10,000
#   Cilium: the L7 base with Envoy's access log off, every policy with it on and Hubble metrics (the one-node sets)
SV=3
side p1-side main N0-nosidecar,L2-l7,L2all-all,I2-l7,I2all-all CS_SERVERS=$SV
step p1-amb-install bash "$OV/mesh2n.sh" ambient-install
r2n p1-amb-1x2 main/amb-b-1x2 A2-l7,A2all-all WP_PLACE=b OB_WAYPOINT_REPLICAS=1 OB_WAYPOINT_WORKERS=2 CS_SERVERS=$SV \
    CS_POINTS=one:64,1000:64,2500:64,5000:64,one:1024,1000:1024,2500:1024,5000:1024,one:16384,1000:16384,2500:16384
r2n p1-amb-1x4 main/amb-b-1x4 A2-l7,A2all-all WP_PLACE=b OB_WAYPOINT_REPLICAS=1 OB_WAYPOINT_WORKERS=4 CS_SERVERS=$SV \
    CS_POINTS=10000:64,10000:1024,5000:16384
r2n p1-amb-2x4 main/amb-ab-2x4 A2-l7,A2all-all WP_PLACE=ab OB_WAYPOINT_REPLICAS=2 OB_WAYPOINT_WORKERS=4 CS_SERVERS=$SV \
    CS_POINTS=10000:16384
drop_ns
step p1-amb-restore bash "$OV/mesh2n.sh" ambient-restore
cil p1-cil main C2-l7 nolog CS_SERVERS=$SV
cil p1-cil-met main C2all-all met CS_SERVERS=$SV

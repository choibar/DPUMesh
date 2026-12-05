# phase 0c, step 2: the points where 1 x 2 capped (busiest waypoint thread >= 0.8 core in A2-l7 or A2all-all):
# 64 B and 1 KiB at 10,000 calls/s, 16 KiB at 5,000 and 10,000. The 1-replica waypoint on jet1 (b: 0.66 core less than
# on jet2 summed over the 17 points both 1 x 2 runs passed), then 2 x 4 (one replica per node).
SV=3
P=10000:64,10000:1024,5000:16384,10000:16384
amb p0c-b-1x4 wp/amb-b-1x4 A2-l7,A2all-all b 1x4 CS_POINTS=$P CS_SERVERS=$SV CS_WP_STOP=0.8
amb p0c-ab-2x4 wp/amb-ab-2x4 A2-l7,A2all-all ab 2x4 CS_POINTS=$P CS_SERVERS=$SV CS_WP_STOP=0.8

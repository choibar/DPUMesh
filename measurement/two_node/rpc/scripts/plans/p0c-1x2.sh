# phase 0c, step 1: the 1-replica waypoint 1 x 2 on jet2 (a, the server node) and on jet1 (b, the client node), both
# ambient configurations, every size from 1,000 calls/s up; a size's higher rates are skipped once its busiest waypoint
# thread reaches 0.8 core (CS_WP_STOP). The node with the lower host CPU over the points both measured is the
# 1-replica waypoint's node; the larger settings start where 1 x 2 capped.
SV=3      # phase 0b: the smallest server pod count with every thread below 0.8 core (Istio 0.792-0.796 at 10,000 calls/s, 16 KiB)
P=1000:64,2500:64,5000:64,10000:64,1000:1024,2500:1024,5000:1024,10000:1024,1000:16384,2500:16384,5000:16384,10000:16384
amb p0c-a-1x2 wp/amb-a-1x2 A2-l7,A2all-all a 1x2 CS_POINTS=$P CS_SERVERS=$SV CS_WP_STOP=0.8
amb p0c-b-1x2 wp/amb-b-1x2 A2-l7,A2all-all b 1x2 CS_POINTS=$P CS_SERVERS=$SV CS_WP_STOP=0.8

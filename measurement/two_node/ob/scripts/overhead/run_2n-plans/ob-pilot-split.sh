# run_2n.sh plan=: OB pilot on the split layout (frontends on jet1, every other pod on jet2, k6 on rapids4), before
# the campaign: does the load path through jet1's kube-proxy carry every load, where each L7 base's curve ends (which
# node is full, which thread is busiest, the load generator's link), and where the ambient waypoint should run.
# Loads at 1,000 req/s steps, each configuration ended by the load-curve rule ($STOP). Application threads and their
# CPU wait recorded (OB_APP_THREADS=1).
L=split
UP=$(seq -s, 1000 1000 10000)
side pilot-n0 pilot/split $L N0-nosidecar "$(seq -s, 1000 1000 16000)" $STOP OB_APP_THREADS=1
side pilot-side pilot/split $L L2-l7,I2-l7 "$UP" $STOP OB_APP_THREADS=1
cil pilot-cil pilot/split $L C2-l7 "$UP" nolog $STOP OB_APP_THREADS=1
# ambient: the waypoint's settings of the one-node set, each placed with the backends (a: jet2) or with the frontends
# (b: jet1); 2 x 4 also one replica on each node (ab). One ambient install: no L4 configuration in it
step pilot-amb-install bash "$OV/mesh2n.sh" ambient-install
for p in a b; do
    r2n pilot-amb-1x2-$p pilot/split/amb-1x2-$p $L A2-l7 100,250 WP_PLACE=$p OB_WAYPOINT_REPLICAS=1 OB_WAYPOINT_WORKERS=2 OB_APP_THREADS=1
    r2n pilot-amb-1x8-$p pilot/split/amb-1x8-$p $L A2-l7 250,500 WP_PLACE=$p OB_WAYPOINT_REPLICAS=1 OB_WAYPOINT_WORKERS=8 OB_APP_THREADS=1
done
for p in ab a b; do
    r2n pilot-amb-2x4-$p pilot/split/amb-2x4-$p $L A2-l7 "$UP" WP_PLACE=$p OB_WAYPOINT_REPLICAS=2 OB_WAYPOINT_WORKERS=4 $STOP OB_APP_THREADS=1
done
drop_ns
step pilot-amb-restore bash "$OV/mesh2n.sh" ambient-restore
